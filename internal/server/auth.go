package server

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strings"
	"time"
	"unicode"

	"golang.org/x/crypto/bcrypt"

	"mysql-load-monitor/internal/store"
)

const sessionCookieName = "loadmon_session"

var (
	errInvalidUsername = errors.New("invalid username")
	errInvalidPassword = errors.New("invalid password")
	errUserExists      = errors.New("user exists")
	errSessionNotFound = errors.New("session not found")
)

type authenticatedSession struct {
	username  string
	expiresAt time.Time
}

func (s *Server) createUser(ctx context.Context, username, password string) error {
	normalized, err := validateUsername(username)
	if err != nil {
		return err
	}
	if len(password) < 8 || len(password) > 72 {
		return errInvalidPassword
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return errInvalidPassword
	}
	if err := s.store.CreateUser(ctx, normalized, string(hash), s.config.Now()); err != nil {
		if errors.Is(err, store.ErrUserExists) {
			return errUserExists
		}
		return err
	}
	return nil
}

func validateUsername(username string) (string, error) {
	normalized := strings.TrimSpace(username)
	if normalized == "" || len([]byte(normalized)) > 128 {
		return "", errInvalidUsername
	}
	for _, character := range normalized {
		if unicode.IsSpace(character) || unicode.IsControl(character) {
			return "", errInvalidUsername
		}
	}
	return normalized, nil
}

func (s *Server) authenticateUser(ctx context.Context, username, password string) (int64, bool) {
	normalized, err := validateUsername(username)
	if err != nil {
		_ = bcrypt.CompareHashAndPassword(s.dummyHash, []byte(password))
		return 0, false
	}
	credential, err := s.store.UserCredentialByUsername(ctx, normalized)
	if errors.Is(err, store.ErrNotFound) {
		_ = bcrypt.CompareHashAndPassword(s.dummyHash, []byte(password))
		return 0, false
	}
	if err != nil {
		return 0, false
	}
	if bcrypt.CompareHashAndPassword([]byte(credential.PasswordHash), []byte(password)) != nil {
		return 0, false
	}
	return credential.UserID, true
}

func (s *Server) createSession(ctx context.Context, userID int64) (string, time.Time, error) {
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", time.Time{}, err
	}
	token := base64.RawURLEncoding.EncodeToString(raw)
	tokenHash := sha256.Sum256([]byte(token))
	now := s.config.Now().UTC()
	expiresAt := now.Add(s.config.SessionTTL)
	if err := s.store.CreateSession(ctx, tokenHash[:], userID, now, expiresAt); err != nil {
		return "", time.Time{}, err
	}
	return token, expiresAt, nil
}

func (s *Server) lookupSession(ctx context.Context, token string) (authenticatedSession, error) {
	tokenHash := sha256.Sum256([]byte(token))
	session, err := s.store.ActiveSession(ctx, tokenHash[:], s.config.Now())
	if errors.Is(err, store.ErrNotFound) {
		return authenticatedSession{}, errSessionNotFound
	}
	if err != nil {
		return authenticatedSession{}, err
	}
	return authenticatedSession{
		username:  session.Username,
		expiresAt: session.ExpiresAt,
	}, nil
}

func (s *Server) deleteSession(ctx context.Context, token string) error {
	if token == "" {
		return nil
	}
	tokenHash := sha256.Sum256([]byte(token))
	return s.store.DeleteSession(ctx, tokenHash[:])
}
