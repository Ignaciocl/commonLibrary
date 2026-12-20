package auth_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	cip "github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider"
	"github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider/types"
)

// The tests run against a Cognito user pool created in TestMain and deleted
// afterwards, on one of:
//   - Default: the official AWS Emulator in Docker. TestMain starts it with
//     `make aws-emulator` and stops it when the tests end.
//   - COGNITO_TEST_AWS=1: real AWS Cognito with your default credentials.
//     SignUp/ForgotPassword send real emails to @example.com addresses.

// emulatorDir is where `make aws-emulator` makes the emulator write its CA
// and generated credentials.
const emulatorDir = "../tmp/aws-emulator/9297"

var (
	admin *cip.Client // test-side client for setup and checks; not the code under test
	pool  testPool
)

type testPool struct {
	id             string
	publicClientID string // app client without secret
	secretClientID string // app client with a generated secret
}

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	ctx := context.Background()
	if os.Getenv("COGNITO_TEST_AWS") != "1" {
		stop, err := startEmulator()
		defer stop()
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		if err := useEmulator(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
	}
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, "load AWS config:", err)
		return 1
	}
	admin = cip.NewFromConfig(cfg)

	pool, err = createPool(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, "create user pool:", err)
		return 1
	}
	defer admin.DeleteUserPool(ctx, &cip.DeleteUserPoolInput{UserPoolId: &pool.id})
	return m.Run()
}

// startEmulator starts a fresh emulator through the Makefile. A container
// left over from an interrupted run is removed first.
func startEmulator() (stop func(), err error) {
	stop = func() { _ = exec.Command("make", "-C", "..", "aws-emulator-stop").Run() }
	stop()
	if err := os.RemoveAll(emulatorDir); err != nil {
		return stop, err
	}
	if out, err := exec.Command("make", "-C", "..", "aws-emulator").CombinedOutput(); err != nil {
		return stop, fmt.Errorf("make aws-emulator (is Docker running?): %w\n%s", err, out)
	}
	return stop, nil
}

// useEmulator points the AWS environment, read by both the code under test
// and the setup client, at the emulator, so nothing can reach real AWS.
func useEmulator() error {
	dir, err := filepath.Abs(emulatorDir)
	if err != nil {
		return err
	}
	// The emulator writes its credentials a moment after the container starts.
	for i := 0; ; i++ {
		if _, err := os.Stat(filepath.Join(dir, "emulator_credentials")); err == nil {
			break
		}
		if i == 100 {
			return fmt.Errorf("AWS Emulator did not start: no credentials in %s", dir)
		}
		time.Sleep(100 * time.Millisecond)
	}
	for _, k := range []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_PROFILE", "AWS_DEFAULT_PROFILE"} {
		os.Unsetenv(k)
	}
	for k, v := range map[string]string{
		"AWS_ENDPOINT_URL":            "https://127.0.0.1:9297",
		"AWS_CA_BUNDLE":               filepath.Join(dir, "ca.pem"),
		"AWS_SHARED_CREDENTIALS_FILE": filepath.Join(dir, "emulator_credentials"),
		"AWS_CONFIG_FILE":             os.DevNull, // keep ~/.aws/config out
		"AWS_REGION":                  "us-east-1",
		"AWS_EC2_METADATA_DISABLED":   "true",
	} {
		os.Setenv(k, v)
	}
	return nil
}

// createPool mirrors a typical production pool: email is the username,
// email is auto-verified, account recovery by verified email, a password
// policy, and app clients that allow the password (user and admin), SRP
// and refresh-token flows.
func createPool(ctx context.Context) (testPool, error) {
	out, err := admin.CreateUserPool(ctx, &cip.CreateUserPoolInput{
		PoolName:               aws.String(fmt.Sprintf("commonlib-test-%d", time.Now().UnixNano())),
		UsernameAttributes:     []types.UsernameAttributeType{types.UsernameAttributeTypeEmail},
		AutoVerifiedAttributes: []types.VerifiedAttributeType{types.VerifiedAttributeTypeEmail},
		Policies: &types.UserPoolPolicyType{PasswordPolicy: &types.PasswordPolicyType{
			MinimumLength:    aws.Int32(8),
			RequireLowercase: true,
			RequireUppercase: true,
			RequireNumbers:   true,
			RequireSymbols:   true,
		}},
		AccountRecoverySetting: &types.AccountRecoverySettingType{RecoveryMechanisms: []types.RecoveryOptionType{
			{Name: types.RecoveryOptionNameTypeVerifiedEmail, Priority: aws.Int32(1)},
		}},
	})
	if err != nil {
		return testPool{}, err
	}
	p := testPool{id: *out.UserPool.Id}
	if p.publicClientID, err = createAppClient(ctx, p.id, false); err != nil {
		return p, err
	}
	if p.secretClientID, err = createAppClient(ctx, p.id, true); err != nil {
		return p, err
	}
	return p, nil
}

func createAppClient(ctx context.Context, poolID string, secret bool) (string, error) {
	out, err := admin.CreateUserPoolClient(ctx, &cip.CreateUserPoolClientInput{
		UserPoolId:     &poolID,
		ClientName:     aws.String(fmt.Sprintf("client-secret-%t", secret)),
		GenerateSecret: secret,
		ExplicitAuthFlows: []types.ExplicitAuthFlowsType{
			types.ExplicitAuthFlowsTypeAllowUserPasswordAuth,
			types.ExplicitAuthFlowsTypeAllowAdminUserPasswordAuth,
			types.ExplicitAuthFlowsTypeAllowUserSrpAuth,
			types.ExplicitAuthFlowsTypeAllowRefreshTokenAuth,
		},
		PreventUserExistenceErrors: types.PreventUserExistenceErrorTypesEnabled,
	})
	if err != nil {
		return "", err
	}
	return *out.UserPoolClient.ClientId, nil
}

const testPassword = "Passw0rd!x"

var emailSeq atomic.Int64

// newEmail returns an address no other (sub)test or run uses.
func newEmail(t *testing.T) string {
	h := fnv.New32a()
	h.Write([]byte(t.Name()))
	return fmt.Sprintf("u%x-%d-%d@example.com", h.Sum32(), time.Now().UnixNano(), emailSeq.Add(1))
}

// newConfirmedUser creates a confirmed user with a verified email and a
// permanent password, the state a user is in after finishing sign-up.
func newConfirmedUser(t *testing.T) (email, password string) {
	t.Helper()
	ctx := context.Background()
	email = newEmail(t)
	_, err := admin.AdminCreateUser(ctx, &cip.AdminCreateUserInput{
		UserPoolId:    &pool.id,
		Username:      &email,
		MessageAction: types.MessageActionTypeSuppress,
		UserAttributes: []types.AttributeType{
			{Name: aws.String("email"), Value: &email},
			{Name: aws.String("email_verified"), Value: aws.String("true")},
		},
	})
	if err != nil {
		t.Fatalf("AdminCreateUser: %v", err)
	}
	_, err = admin.AdminSetUserPassword(ctx, &cip.AdminSetUserPasswordInput{
		UserPoolId: &pool.id,
		Username:   &email,
		Password:   aws.String(testPassword),
		Permanent:  true,
	})
	if err != nil {
		t.Fatalf("AdminSetUserPassword: %v", err)
	}
	return email, testPassword
}

// newUnconfirmedUser signs a user up through Cognito directly and leaves it
// unconfirmed, like someone who never entered the verification code.
func newUnconfirmedUser(t *testing.T) (email, password string) {
	t.Helper()
	email = newEmail(t)
	_, err := admin.SignUp(context.Background(), &cip.SignUpInput{
		ClientId: &pool.publicClientID,
		Username: &email,
		Password: aws.String(testPassword),
	})
	if err != nil {
		t.Fatalf("SignUp: %v", err)
	}
	return email, testPassword
}

func confirmUser(t *testing.T, email string) {
	t.Helper()
	_, err := admin.AdminConfirmSignUp(context.Background(), &cip.AdminConfirmSignUpInput{
		UserPoolId: &pool.id,
		Username:   &email,
	})
	if err != nil {
		t.Fatalf("AdminConfirmSignUp: %v", err)
	}
}

// userStatus returns the user's Cognito status, or "" if it does not exist.
func userStatus(t *testing.T, email string) types.UserStatusType {
	t.Helper()
	out, err := admin.AdminGetUser(context.Background(), &cip.AdminGetUserInput{
		UserPoolId: &pool.id,
		Username:   &email,
	})
	if _, ok := errors.AsType[*types.UserNotFoundException](err); ok {
		return ""
	}
	if err != nil {
		t.Fatalf("AdminGetUser: %v", err)
	}
	return out.UserStatus
}

// assertAccessTokenBelongsTo checks Cognito itself accepts the access token
// and that it identifies email's user.
func assertAccessTokenBelongsTo(t *testing.T, accessToken, email string) {
	t.Helper()
	out, err := admin.GetUser(context.Background(), &cip.GetUserInput{AccessToken: &accessToken})
	if err != nil {
		t.Fatalf("Cognito rejected the access token: %v", err)
	}
	for _, a := range out.UserAttributes {
		if *a.Name == "email" {
			if *a.Value != email {
				t.Fatalf("access token is for %s, want %s", *a.Value, email)
			}
			return
		}
	}
	t.Fatalf("access token user has no email attribute")
}

// newTemporaryPasswordUser creates a user the way an admin invite does: it
// must change its temporary password before it can get tokens.
func newTemporaryPasswordUser(t *testing.T) (email, password string) {
	t.Helper()
	email = newEmail(t)
	_, err := admin.AdminCreateUser(context.Background(), &cip.AdminCreateUserInput{
		UserPoolId:        &pool.id,
		Username:          &email,
		TemporaryPassword: aws.String(testPassword),
		MessageAction:     types.MessageActionTypeSuppress,
		UserAttributes: []types.AttributeType{
			{Name: aws.String("email"), Value: &email},
			{Name: aws.String("email_verified"), Value: aws.String("true")},
		},
	})
	if err != nil {
		t.Fatalf("AdminCreateUser: %v", err)
	}
	return email, testPassword
}

func signOutEverywhere(t *testing.T, email string) {
	t.Helper()
	_, err := admin.AdminUserGlobalSignOut(context.Background(), &cip.AdminUserGlobalSignOutInput{
		UserPoolId: &pool.id,
		Username:   &email,
	})
	if err != nil {
		t.Fatalf("AdminUserGlobalSignOut: %v", err)
	}
}

// userAttribute returns one attribute of the user as Cognito stores it.
func userAttribute(t *testing.T, email, name string) string {
	t.Helper()
	out, err := admin.AdminGetUser(context.Background(), &cip.AdminGetUserInput{
		UserPoolId: &pool.id,
		Username:   &email,
	})
	if err != nil {
		t.Fatalf("AdminGetUser: %v", err)
	}
	for _, a := range out.UserAttributes {
		if *a.Name == name {
			return aws.ToString(a.Value)
		}
	}
	return ""
}

// claims decodes a JWT's payload without verifying it; Cognito accepting the
// token is checked separately with GetUser.
func claims(t *testing.T, jwt string) map[string]any {
	t.Helper()
	parts := strings.Split(jwt, ".")
	if len(parts) != 3 {
		t.Fatalf("not a JWT: %q", jwt)
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("decode JWT payload: %v", err)
	}
	var c map[string]any
	if err := json.Unmarshal(raw, &c); err != nil {
		t.Fatalf("parse JWT payload: %v", err)
	}
	return c
}

// assertErrorIs fails unless err wraps the Cognito exception E, so callers
// can tell e.g. a wrong password from an unconfirmed account.
func assertErrorIs[E error](t *testing.T, err error) {
	t.Helper()
	if _, ok := errors.AsType[E](err); !ok {
		var want E
		t.Fatalf("error = %v, want %T", err, want)
	}
}
