package auth

import "context"

type JWTToken struct {
	AccessToken  string `json:"accessToken"`
	IdToken      string `json:"idToken"`
	ExpiresIn    int32  `json:"expiresIn"`
	RefreshToken string `json:"refreshToken"`
	TokenType    string `json:"tokenType"`
}

type Client interface {
	SignIn(ctx context.Context, email, password string) (JWTToken, error)
	SignUp(ctx context.Context, email, password string) error
	InitForgotPassword(ctx context.Context, email string) error
	ConfirmForgotPassword(ctx context.Context, email, code, newPassword string) error
	RefreshToken(ctx context.Context, refreshToken string) (JWTToken, error)
}
