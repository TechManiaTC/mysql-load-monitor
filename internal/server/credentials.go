package server

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"

	"mysql-load-monitor/internal/store"
)

const agentTokenPrefix = "lma_"

var (
	errInvalidCredentialRegistration = errors.New("invalid credential registration")
	errInstanceConflict              = errors.New("instance conflict")
	errCredentialExists              = errors.New("credential exists")
)

type agentCredentialInput struct {
	InstanceID     string
	Alias          string
	InstanceNumber string
	TargetDatabase string
}

type createdAgentCredential struct {
	CredentialID string
	InstanceID   string
	Token        string
}

func (s *Server) createAgentCredential(
	ctx context.Context,
	input agentCredentialInput,
) (createdAgentCredential, error) {
	instanceID := strings.TrimSpace(input.InstanceID)
	alias := strings.TrimSpace(input.Alias)
	instanceNumber := strings.TrimSpace(input.InstanceNumber)
	targetDatabase := strings.TrimSpace(input.TargetDatabase)
	if !validCredentialIdentifier(instanceID, 128) ||
		!validDisplayAlias(alias) ||
		!validCredentialIdentifier(instanceNumber, 64) ||
		!validCredentialIdentifier(targetDatabase, 64) {
		return createdAgentCredential{}, errInvalidCredentialRegistration
	}

	credentialID, err := randomIdentifier("cred_", 12)
	if err != nil {
		return createdAgentCredential{}, err
	}
	rawToken := make([]byte, 32)
	if _, err := rand.Read(rawToken); err != nil {
		return createdAgentCredential{}, err
	}
	token := agentTokenPrefix + base64.RawURLEncoding.EncodeToString(rawToken)
	tokenHash := sha256.Sum256([]byte(token))
	err = s.store.CreateAgentCredential(ctx, store.AgentCredentialRegistration{
		CredentialID:   credentialID,
		InstanceID:     instanceID,
		Alias:          alias,
		InstanceNumber: instanceNumber,
		TargetDatabase: targetDatabase,
		TokenHash:      tokenHash[:],
		CreatedAt:      s.config.Now().UTC(),
	})
	if err != nil {
		switch {
		case errors.Is(err, store.ErrInstanceConflict):
			return createdAgentCredential{}, errInstanceConflict
		case errors.Is(err, store.ErrCredentialExists):
			return createdAgentCredential{}, errCredentialExists
		default:
			return createdAgentCredential{}, err
		}
	}
	return createdAgentCredential{
		CredentialID: credentialID,
		InstanceID:   instanceID,
		Token:        token,
	}, nil
}

func (s *Server) revokeAgentCredential(ctx context.Context, credentialID string) (bool, error) {
	normalized := strings.TrimSpace(credentialID)
	if normalized == "" {
		return false, errInvalidCredentialRegistration
	}
	return s.store.RevokeAgentCredential(ctx, normalized, s.config.Now().UTC())
}

func randomIdentifier(prefix string, byteCount int) (string, error) {
	random := make([]byte, byteCount)
	if _, err := rand.Read(random); err != nil {
		return "", err
	}
	return prefix + base64.RawURLEncoding.EncodeToString(random), nil
}

func validDisplayAlias(value string) bool {
	if value == "" || len(value) > 128 || !utf8.ValidString(value) {
		return false
	}
	for _, character := range value {
		if unicode.IsControl(character) {
			return false
		}
	}
	return true
}

func validCredentialIdentifier(value string, maxLength int) bool {
	if value == "" || len(value) > maxLength || strings.Contains(value, "..") {
		return false
	}
	for index := 0; index < len(value); index++ {
		current := value[index]
		alphanumeric := (current >= 'a' && current <= 'z') ||
			(current >= 'A' && current <= 'Z') ||
			(current >= '0' && current <= '9')
		if alphanumeric {
			continue
		}
		if index == 0 || index == len(value)-1 {
			return false
		}
		if current != '.' && current != '_' && current != ':' && current != '-' {
			return false
		}
	}
	return true
}
