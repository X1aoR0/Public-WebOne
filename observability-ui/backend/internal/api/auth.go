package api

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"
)

const sessionCookieName = "webone_dashboard_session"

type sessionClaims struct {
	Username  string `json:"username"`
	ExpiresAt int64  `json:"expires_at"`
}

type loginRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	if !s.authEnabled() {
		if s.localAuthBypass() {
			writeJSON(w, http.StatusOK, map[string]any{
				"authenticated": true,
				"username":      "local",
			})
			return
		}
		writeError(w, http.StatusServiceUnavailable, errors.New("dashboard authentication is not configured"))
		return
	}

	var input loginRequest
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		writeError(w, http.StatusBadRequest, errors.New("invalid login payload"))
		return
	}
	if !constantTimeEqual(strings.TrimSpace(input.Username), s.authUsername) ||
		!constantTimeEqual(input.Password, s.authPassword) {
		writeError(w, http.StatusUnauthorized, errors.New("invalid username or password"))
		return
	}

	expiresAt := time.Now().Add(s.sessionTTL)
	token, err := s.signSession(sessionClaims{
		Username:  s.authUsername,
		ExpiresAt: expiresAt.Unix(),
	})
	if err != nil {
		writeError(w, http.StatusInternalServerError, errors.New("failed to create session"))
		return
	}
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    token,
		Path:     "/",
		Expires:  expiresAt,
		MaxAge:   int(s.sessionTTL.Seconds()),
		HttpOnly: true,
		Secure:   s.secureCookie,
		SameSite: http.SameSiteStrictMode,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"authenticated": true,
		"username":      s.authUsername,
	})
}

func (s *Server) logout(w http.ResponseWriter, _ *http.Request) {
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    "",
		Path:     "/",
		MaxAge:   -1,
		HttpOnly: true,
		Secure:   s.secureCookie,
		SameSite: http.SameSiteStrictMode,
	})
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) authStatus(w http.ResponseWriter, r *http.Request) {
	if s.localAuthBypass() {
		writeJSON(w, http.StatusOK, map[string]any{
			"authenticated": true,
			"username":      "local",
		})
		return
	}
	claims, ok := s.authenticatedClaims(r)
	if !ok {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"authenticated": false})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"authenticated": true,
		"username":      claims.Username,
	})
}

func (s *Server) requireAuthentication(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.authEnabled() {
			if s.localAuthBypass() {
				next.ServeHTTP(w, r)
				return
			}
			writeError(w, http.StatusServiceUnavailable, errors.New("dashboard authentication is not configured"))
			return
		}
		if _, ok := s.authenticatedClaims(r); !ok {
			writeError(w, http.StatusUnauthorized, errors.New("authentication required"))
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) authenticatedClaims(r *http.Request) (sessionClaims, bool) {
	cookie, err := r.Cookie(sessionCookieName)
	if err != nil {
		return sessionClaims{}, false
	}
	claims, err := s.verifySession(cookie.Value)
	if err != nil || claims.ExpiresAt <= time.Now().Unix() || claims.Username != s.authUsername {
		return sessionClaims{}, false
	}
	return claims, true
}

func (s *Server) signSession(claims sessionClaims) (string, error) {
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	encodedPayload := base64.RawURLEncoding.EncodeToString(payload)
	signature := s.sessionSignature(encodedPayload)
	return encodedPayload + "." + base64.RawURLEncoding.EncodeToString(signature), nil
}

func (s *Server) verifySession(token string) (sessionClaims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 2 {
		return sessionClaims{}, errors.New("invalid session")
	}
	providedSignature, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil || !hmac.Equal(providedSignature, s.sessionSignature(parts[0])) {
		return sessionClaims{}, errors.New("invalid session signature")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return sessionClaims{}, errors.New("invalid session payload")
	}
	var claims sessionClaims
	if err := json.Unmarshal(payload, &claims); err != nil {
		return sessionClaims{}, errors.New("invalid session claims")
	}
	return claims, nil
}

func (s *Server) sessionSignature(payload string) []byte {
	mac := hmac.New(sha256.New, []byte(s.sessionSecret))
	_, _ = mac.Write([]byte(payload))
	return mac.Sum(nil)
}

func (s *Server) authEnabled() bool {
	return s.authUsername != "" && s.authPassword != "" && s.sessionSecret != ""
}

func (s *Server) localAuthBypass() bool {
	return !s.authEnabled() && (s.environment == "" || s.environment == "local")
}

func constantTimeEqual(left string, right string) bool {
	leftHash := sha256.Sum256([]byte(left))
	rightHash := sha256.Sum256([]byte(right))
	return subtle.ConstantTimeCompare(leftHash[:], rightHash[:]) == 1 &&
		subtle.ConstantTimeEq(int32(len(left)), int32(len(right))) == 1
}
