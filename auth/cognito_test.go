package auth_test

import (
	"context"
	"testing"

	"github.com/Ignaciocl/commonLibrary/auth"
	"github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider/types"
)

// newClient builds the client under test for one of the pool's app clients.
// It is the only place that calls the constructor.
func newClient(t *testing.T, clientID string) auth.Client {
	t.Helper()
	c, err := auth.CreateCognitoClient(context.Background(), clientID, pool.id)
	if err != nil {
		t.Fatalf("CreateCognitoClient: %v", err)
	}
	return noPanic{t, c}
}

// noPanic turns a panic in the client into a failure of the current test, so
// one unimplemented method doesn't abort the whole package run.
type noPanic struct {
	t *testing.T
	c auth.Client
}

func (n noPanic) recover() {
	if r := recover(); r != nil {
		n.t.Fatalf("panic: %v", r)
	}
}

func (n noPanic) SignIn(ctx context.Context, email, password string) (_ auth.JWTToken, _ error) {
	defer n.recover()
	return n.c.SignIn(ctx, email, password)
}

func (n noPanic) SignUp(ctx context.Context, email, password string) (_ error) {
	defer n.recover()
	return n.c.SignUp(ctx, email, password)
}

func (n noPanic) InitForgotPassword(ctx context.Context, email string) (_ error) {
	defer n.recover()
	return n.c.InitForgotPassword(ctx, email)
}

func (n noPanic) ConfirmForgotPassword(ctx context.Context, email, code, newPassword string) (_ error) {
	defer n.recover()
	return n.c.ConfirmForgotPassword(ctx, email, code, newPassword)
}

func (n noPanic) RefreshToken(ctx context.Context, refreshToken string) (_ auth.JWTToken, _ error) {
	defer n.recover()
	return n.c.RefreshToken(ctx, refreshToken)
}

func assertNoTokens(t *testing.T, tok auth.JWTToken) {
	t.Helper()
	if tok != (auth.JWTToken{}) {
		t.Fatalf("got tokens on failure: %+v", tok)
	}
}

// assertTokensFor checks the tokens are complete, issued for clientID to
// email's user, consistent with ExpiresIn, and accepted by Cognito.
func assertTokensFor(t *testing.T, tok auth.JWTToken, clientID, email string) {
	t.Helper()
	if tok.TokenType != "Bearer" {
		t.Fatalf("TokenType = %q, want Bearer", tok.TokenType)
	}
	id := claims(t, tok.IdToken)
	if id["token_use"] != "id" || id["aud"] != clientID || id["email"] != email {
		t.Fatalf("id token claims = %v, want token_use=id aud=%s email=%s", id, clientID, email)
	}
	access := claims(t, tok.AccessToken)
	if access["token_use"] != "access" || access["client_id"] != clientID || access["sub"] != id["sub"] {
		t.Fatalf("access token claims = %v, want token_use=access client_id=%s sub=%v", access, clientID, id["sub"])
	}
	exp, _ := access["exp"].(float64)
	iat, _ := access["iat"].(float64)
	if tok.ExpiresIn <= 0 || int32(exp-iat) != tok.ExpiresIn {
		t.Fatalf("ExpiresIn = %d, access token lives %v s", tok.ExpiresIn, exp-iat)
	}
	assertAccessTokenBelongsTo(t, tok.AccessToken, email)
}

func TestCreateCognitoClient(t *testing.T) {
	t.Run("returns a client for an existing app client", func(t *testing.T) {
		if _, err := auth.CreateCognitoClient(context.Background(), pool.publicClientID, pool.id); err != nil {
			t.Fatalf("CreateCognitoClient: %v", err)
		}
	})

	t.Run("fails for an unknown app client", func(t *testing.T) {
		_, err := auth.CreateCognitoClient(context.Background(), "doesnotexist0000000000000", pool.id)
		assertErrorIs[*types.ResourceNotFoundException](t, err)
	})

	t.Run("fails for an app client of another pool", func(t *testing.T) {
		_, err := auth.CreateCognitoClient(context.Background(), pool.publicClientID, "us-east-1_doesNotExist")
		assertErrorIs[*types.ResourceNotFoundException](t, err)
	})
}

func TestSignIn(t *testing.T) {
	t.Run("returns working tokens for a confirmed user", func(t *testing.T) {
		email, password := newConfirmedUser(t)

		tok, err := newClient(t, pool.publicClientID).SignIn(context.Background(), email, password)
		if err != nil {
			t.Fatalf("SignIn: %v", err)
		}
		if tok.RefreshToken == "" {
			t.Fatal("no refresh token")
		}
		assertTokensFor(t, tok, pool.publicClientID, email)
	})

	t.Run("works with an app client that has a secret", func(t *testing.T) {
		email, password := newConfirmedUser(t)

		tok, err := newClient(t, pool.secretClientID).SignIn(context.Background(), email, password)
		if err != nil {
			t.Fatalf("SignIn: %v", err)
		}
		assertTokensFor(t, tok, pool.secretClientID, email)
	})

	t.Run("rejects bad credentials the same way for wrong password and unknown email", func(t *testing.T) {
		email, _ := newConfirmedUser(t)
		client := newClient(t, pool.publicClientID)

		tok, err := client.SignIn(context.Background(), email, "Wr0ngPass!")
		assertErrorIs[*types.NotAuthorizedException](t, err)
		assertNoTokens(t, tok)

		tok, err = client.SignIn(context.Background(), newEmail(t), testPassword)
		assertErrorIs[*types.NotAuthorizedException](t, err)
		assertNoTokens(t, tok)
	})

	t.Run("tells a user who has not confirmed sign-up apart", func(t *testing.T) {
		email, password := newUnconfirmedUser(t)

		tok, err := newClient(t, pool.publicClientID).SignIn(context.Background(), email, password)
		assertErrorIs[*types.UserNotConfirmedException](t, err)
		assertNoTokens(t, tok)
	})

	t.Run("fails without tokens for an invited user who must change the temporary password", func(t *testing.T) {
		email, password := newTemporaryPasswordUser(t)

		tok, err := newClient(t, pool.publicClientID).SignIn(context.Background(), email, password)
		if err == nil {
			t.Fatal("expected an error")
		}
		assertNoTokens(t, tok)
	})
}

func TestSignUp(t *testing.T) {
	t.Run("registers a confirmed user who can sign in right away", func(t *testing.T) {
		client := newClient(t, pool.publicClientID)
		email := newEmail(t)

		if err := client.SignUp(context.Background(), email, testPassword); err != nil {
			t.Fatalf("SignUp: %v", err)
		}
		if got := userStatus(t, email); got != types.UserStatusTypeConfirmed {
			t.Fatalf("status = %q, want CONFIRMED", got)
		}
		tok, err := client.SignIn(context.Background(), email, testPassword)
		if err != nil {
			t.Fatalf("SignIn after SignUp: %v", err)
		}
		assertTokensFor(t, tok, pool.publicClientID, email)
	})

	t.Run("stores a verified email so the user can recover the password", func(t *testing.T) {
		client := newClient(t, pool.publicClientID)
		email := newEmail(t)

		if err := client.SignUp(context.Background(), email, testPassword); err != nil {
			t.Fatalf("SignUp: %v", err)
		}
		if got := userAttribute(t, email, "email_verified"); got != "true" {
			t.Fatalf("email_verified = %q, want true", got)
		}
		if err := client.InitForgotPassword(context.Background(), email); err != nil {
			t.Fatalf("InitForgotPassword: %v", err)
		}
	})

	t.Run("fails when the email is already registered", func(t *testing.T) {
		email, _ := newConfirmedUser(t)

		err := newClient(t, pool.publicClientID).SignUp(context.Background(), email, testPassword)
		assertErrorIs[*types.UsernameExistsException](t, err)
	})

	t.Run("fails for a password that breaks the pool policy and creates no user", func(t *testing.T) {
		email := newEmail(t)

		err := newClient(t, pool.publicClientID).SignUp(context.Background(), email, "weakpass")
		assertErrorIs[*types.InvalidPasswordException](t, err)
		if got := userStatus(t, email); got != "" {
			t.Fatalf("user was created with status %q", got)
		}
	})
}

func TestForgotPassword(t *testing.T) {
	t.Run("starts recovery for a confirmed user", func(t *testing.T) {
		email, _ := newConfirmedUser(t)

		if err := newClient(t, pool.publicClientID).InitForgotPassword(context.Background(), email); err != nil {
			t.Fatalf("ForgotPassword: %v", err)
		}
	})

	t.Run("works with an app client that has a secret", func(t *testing.T) {
		email, _ := newConfirmedUser(t)

		if err := newClient(t, pool.secretClientID).InitForgotPassword(context.Background(), email); err != nil {
			t.Fatalf("ForgotPassword: %v", err)
		}
	})

	/* responsibility from end user
	t.Run("does not reveal that an email is unregistered", func(t *testing.T) {
		if err := newClient(t, pool.publicClientID).InitForgotPassword(context.Background(), newEmail(t)); err != nil {
			t.Fatalf("ForgotPassword: %v", err)
		}
	})*/

	t.Run("keeps the current password valid until the reset is confirmed", func(t *testing.T) {
		email, password := newConfirmedUser(t)
		client := newClient(t, pool.publicClientID)

		if err := client.InitForgotPassword(context.Background(), email); err != nil {
			t.Fatalf("ForgotPassword: %v", err)
		}
		if _, err := client.SignIn(context.Background(), email, password); err != nil {
			t.Fatalf("SignIn after ForgotPassword: %v", err)
		}
	})
}

func TestConfirmForgotPassword(t *testing.T) {
	t.Run("rejects a wrong code and keeps the current password", func(t *testing.T) {
		email, password := newConfirmedUser(t)
		client := newClient(t, pool.publicClientID)
		if err := client.InitForgotPassword(context.Background(), email); err != nil {
			t.Fatalf("InitForgotPassword: %v", err)
		}

		err := client.ConfirmForgotPassword(context.Background(), email, "000000", "N3wPassw0rd!")
		assertErrorIs[*types.CodeMismatchException](t, err)
		if _, err := client.SignIn(context.Background(), email, password); err != nil {
			t.Fatalf("SignIn with the current password: %v", err)
		}
	})

	t.Run("works with an app client that has a secret", func(t *testing.T) {
		email, _ := newConfirmedUser(t)
		client := newClient(t, pool.secretClientID)
		if err := client.InitForgotPassword(context.Background(), email); err != nil {
			t.Fatalf("InitForgotPassword: %v", err)
		}

		err := client.ConfirmForgotPassword(context.Background(), email, "000000", "N3wPassw0rd!")
		assertErrorIs[*types.CodeMismatchException](t, err) // not a SECRET_HASH rejection
	})
}

func TestRefreshToken(t *testing.T) {
	signIn := func(t *testing.T, clientID string) (auth.Client, auth.JWTToken, string) {
		t.Helper()
		email, password := newConfirmedUser(t)
		client := newClient(t, clientID)
		tok, err := client.SignIn(context.Background(), email, password)
		if err != nil {
			t.Fatalf("SignIn: %v", err)
		}
		return client, tok, email
	}

	t.Run("returns new working tokens for the same user", func(t *testing.T) {
		client, signedIn, email := signIn(t, pool.publicClientID)

		tok, err := client.RefreshToken(context.Background(), signedIn.RefreshToken)
		if err != nil {
			t.Fatalf("RefreshToken: %v", err)
		}
		assertTokensFor(t, tok, pool.publicClientID, email)
	})

	t.Run("returns a refresh token that can refresh again", func(t *testing.T) {
		client, signedIn, email := signIn(t, pool.publicClientID)
		first, err := client.RefreshToken(context.Background(), signedIn.RefreshToken)
		if err != nil {
			t.Fatalf("first RefreshToken: %v", err)
		}

		second, err := client.RefreshToken(context.Background(), first.RefreshToken)
		if err != nil {
			t.Fatalf("second RefreshToken: %v", err)
		}
		assertTokensFor(t, second, pool.publicClientID, email)
	})

	t.Run("works with an app client that has a secret", func(t *testing.T) {
		client, signedIn, email := signIn(t, pool.secretClientID)

		tok, err := client.RefreshToken(context.Background(), signedIn.RefreshToken)
		if err != nil {
			t.Fatalf("RefreshToken: %v", err)
		}
		assertTokensFor(t, tok, pool.secretClientID, email)
	})

	t.Run("fails for an invalid refresh token", func(t *testing.T) {
		tok, err := newClient(t, pool.publicClientID).RefreshToken(context.Background(), "not-a-refresh-token")
		assertErrorIs[*types.NotAuthorizedException](t, err)
		assertNoTokens(t, tok)
	})

	t.Run("fails after the user signs out everywhere", func(t *testing.T) {
		client, signedIn, email := signIn(t, pool.publicClientID)
		signOutEverywhere(t, email)

		tok, err := client.RefreshToken(context.Background(), signedIn.RefreshToken)
		assertErrorIs[*types.NotAuthorizedException](t, err)
		assertNoTokens(t, tok)
	})
}
