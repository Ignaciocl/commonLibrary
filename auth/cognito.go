package auth

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"

	"github.com/Ignaciocl/commonLibrary/utils"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider"
	"github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider/types"
	log "github.com/sirupsen/logrus"
)

type CognitoClient struct {
	clientProvider *cognitoidentityprovider.Client
	client         *types.UserPoolClientType
}

// SignIn Currently this does not handle MFA, if there is a case for that then error is returned.
// This needs to be improved afterwards for amazon pinpoint which may help a lot with more things in the future.
func (c CognitoClient) SignIn(ctx context.Context, email, password string) (JWTToken, error) {
	authParams := map[string]string{"USERNAME": email, "PASSWORD": password}
	if hash := c.secretHash(email); hash != nil {
		authParams["SECRET_HASH"] = *hash
	}
	output, err := c.clientProvider.AdminInitiateAuth(ctx, &cognitoidentityprovider.AdminInitiateAuthInput{
		AuthFlow:       types.AuthFlowTypeAdminUserPasswordAuth,
		AuthParameters: authParams,
		ClientId:       c.client.ClientId,
		UserPoolId:     c.client.UserPoolId,
	})
	if err != nil || output == nil || output.AuthenticationResult == nil {
		var errNil error
		if err == nil && (output == nil || output.AuthenticationResult == nil) {
			errNil = errors.New("output from cognito is nil while err is not present")
		}
		return JWTToken{}, errors.Join(err, errNil)
	}
	outputJwt := output.AuthenticationResult
	errAnyFieldMissing := utils.ErrorIfNil(outputJwt.AccessToken, outputJwt.IdToken, outputJwt.RefreshToken, outputJwt.TokenType)
	if errAnyFieldMissing != nil {
		return JWTToken{}, errAnyFieldMissing
	}
	return JWTToken{
		AccessToken:  *outputJwt.AccessToken,
		IdToken:      *outputJwt.IdToken,
		RefreshToken: *outputJwt.RefreshToken,
		TokenType:    *outputJwt.TokenType,
		ExpiresIn:    outputJwt.ExpiresIn,
	}, nil
}

func (c CognitoClient) SignUp(ctx context.Context, email, password string) error {
	output, err := c.clientProvider.AdminCreateUser(ctx, &cognitoidentityprovider.AdminCreateUserInput{
		UserPoolId:         c.client.UserPoolId,
		Username:           &email,
		ForceAliasCreation: false,
		MessageAction:      types.MessageActionTypeSuppress,
		TemporaryPassword:  &password,
		UserAttributes: []types.AttributeType{
			{Name: aws.String("email"), Value: &email},
			{Name: aws.String("email_verified"), Value: aws.String("true")},
		},
	})
	var errNil error
	if err == nil && output == nil {
		errNil = errors.New("output from cognito is nil while err is not present")
	}
	if finalError := errors.Join(err, errNil); finalError != nil {
		return finalError
	}
	_, err = c.clientProvider.AdminSetUserPassword(ctx, &cognitoidentityprovider.AdminSetUserPasswordInput{
		UserPoolId: c.client.UserPoolId,
		Username:   &email,
		Password:   &password,
		Permanent:  true,
	})
	return err
}

func (c CognitoClient) InitForgotPassword(ctx context.Context, email string) error {
	sh := c.secretHash(email)
	output, err := c.clientProvider.ForgotPassword(ctx, &cognitoidentityprovider.ForgotPasswordInput{
		ClientId:   c.client.ClientId,
		Username:   &email,
		SecretHash: sh,
	})
	var errNil error
	if err == nil && output == nil {
		errNil = errors.New("output from cognito is nil while err is not present")
	}
	return errors.Join(err, errNil)
}

// ConfirmForgotPassword sets a new password using the code sent by InitForgotPassword.
// Parameters:
//   - ctx: controls cancellation and the request deadline.
//   - email: the user's email.
//   - code: the confirmation code the user received.
//   - newPassword: the new password; must satisfy the pool's password policy.
//
// Returns:
//   - error: e.g. CodeMismatchException, ExpiredCodeException or InvalidPasswordException.
func (c CognitoClient) ConfirmForgotPassword(ctx context.Context, email, code, newPassword string) error {
	_, err := c.clientProvider.ConfirmForgotPassword(ctx, &cognitoidentityprovider.ConfirmForgotPasswordInput{
		ClientId:         c.client.ClientId,
		Username:         &email,
		ConfirmationCode: &code,
		Password:         &newPassword,
		SecretHash:       c.secretHash(email),
	})
	return err
}

func (c CognitoClient) RefreshToken(ctx context.Context, refreshToken string) (JWTToken, error) {
	output, err := c.clientProvider.GetTokensFromRefreshToken(ctx, &cognitoidentityprovider.GetTokensFromRefreshTokenInput{
		ClientId:     c.client.ClientId,
		RefreshToken: &refreshToken,
		ClientSecret: c.client.ClientSecret,
	})
	if err != nil || output == nil || output.AuthenticationResult == nil {
		if err == nil && (output == nil || output.AuthenticationResult == nil) {
			err = errors.New("output from cognito is nil while err is not present")
		}
		return JWTToken{}, err
	}
	outputJwt := output.AuthenticationResult
	if err = utils.ErrorIfNil[string](outputJwt.AccessToken, outputJwt.IdToken, outputJwt.TokenType); err != nil {
		return JWTToken{}, err
	}
	refreshTokenTBR := refreshToken
	if c.client.RefreshTokenRotation != nil && c.client.RefreshTokenRotation.Feature == types.FeatureTypeEnabled {
		if err = utils.ErrorIfNil(outputJwt.RefreshToken); err != nil {
			return JWTToken{}, err
		}
		refreshTokenTBR = *outputJwt.RefreshToken
	}
	return JWTToken{
		AccessToken:  *outputJwt.AccessToken,
		IdToken:      *outputJwt.IdToken,
		RefreshToken: refreshTokenTBR,
		TokenType:    *outputJwt.TokenType,
		ExpiresIn:    outputJwt.ExpiresIn,
	}, nil
}

func CreateCognitoClient(ctx context.Context, clientId, userPoolId string) (CognitoClient, error) {
	sdkConfig, err := config.LoadDefaultConfig(ctx)

	if err != nil {
		log.Errorf("Couldn't load default configuration. %s", err.Error())
		return CognitoClient{}, err
	}
	awsCognitoClient := cognitoidentityprovider.NewFromConfig(sdkConfig)
	specificClient, err := awsCognitoClient.DescribeUserPoolClient(ctx, &cognitoidentityprovider.DescribeUserPoolClientInput{ClientId: &clientId, UserPoolId: &userPoolId})
	if err != nil || specificClient == nil {
		return CognitoClient{}, err
	}
	cc := CognitoClient{awsCognitoClient, specificClient.UserPoolClient}
	return cc, err
}

// secretHash computes the SECRET_HASH required by app clients with a secret.
// Parameters:
//   - username: the username sent in the request.
//
// Returns:
//   - *string: the hash, or nil if the app client has no secret.
func (c CognitoClient) secretHash(username string) *string {
	if c.client.ClientSecret == nil {
		return nil
	}
	mac := hmac.New(sha256.New, []byte(*c.client.ClientSecret))
	mac.Write([]byte(username + *c.client.ClientId))
	hash := base64.StdEncoding.EncodeToString(mac.Sum(nil))
	return &hash
}
