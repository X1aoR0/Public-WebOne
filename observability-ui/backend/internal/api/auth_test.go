package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestAuthenticationFlow_BitsUT(t *testing.T) {
	handler := New(&fakeStore{}, Config{
		Environment:   "ecs",
		AuthUsername:  "admin",
		AuthPassword:  "strong-password",
		SessionSecret: "0123456789abcdef0123456789abcdef",
		SessionTTL:    time.Hour,
	})

	protected := httptest.NewRecorder()
	handler.ServeHTTP(protected, httptest.NewRequest(http.MethodGet, "/api/overview", nil))
	if protected.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d, want %d", protected.Code, http.StatusUnauthorized)
	}

	loginBody, err := json.Marshal(loginRequest{Username: "admin", Password: "strong-password"})
	if err != nil {
		t.Fatal(err)
	}
	login := httptest.NewRecorder()
	handler.ServeHTTP(login, httptest.NewRequest(http.MethodPost, "/api/auth/login", bytes.NewReader(loginBody)))
	if login.Code != http.StatusOK {
		t.Fatalf("login status = %d, body=%s", login.Code, login.Body.String())
	}
	cookies := login.Result().Cookies()
	if len(cookies) != 1 || cookies[0].Name != sessionCookieName || !cookies[0].HttpOnly {
		t.Fatalf("cookies = %+v", cookies)
	}

	sessionRequest := httptest.NewRequest(http.MethodGet, "/api/auth/session", nil)
	sessionRequest.AddCookie(cookies[0])
	session := httptest.NewRecorder()
	handler.ServeHTTP(session, sessionRequest)
	if session.Code != http.StatusOK || !strings.Contains(session.Body.String(), `"username":"admin"`) {
		t.Fatalf("session status=%d body=%s", session.Code, session.Body.String())
	}

	overviewRequest := httptest.NewRequest(http.MethodGet, "/api/overview", nil)
	overviewRequest.AddCookie(cookies[0])
	overview := httptest.NewRecorder()
	handler.ServeHTTP(overview, overviewRequest)
	if overview.Code != http.StatusOK {
		t.Fatalf("authenticated overview status=%d body=%s", overview.Code, overview.Body.String())
	}
}

func TestAuthenticationRejectsInvalidCredentialsAndTamperedSession_BitsUT(t *testing.T) {
	handler := New(&fakeStore{}, Config{
		Environment:   "ecs",
		AuthUsername:  "admin",
		AuthPassword:  "strong-password",
		SessionSecret: "0123456789abcdef0123456789abcdef",
	})

	badLogin := httptest.NewRecorder()
	handler.ServeHTTP(
		badLogin,
		httptest.NewRequest(http.MethodPost, "/api/auth/login", strings.NewReader(`{"username":"admin","password":"wrong"}`)),
	)
	if badLogin.Code != http.StatusUnauthorized {
		t.Fatalf("bad login status = %d", badLogin.Code)
	}

	sessionRequest := httptest.NewRequest(http.MethodGet, "/api/auth/session", nil)
	sessionRequest.AddCookie(&http.Cookie{Name: sessionCookieName, Value: "tampered.session"})
	session := httptest.NewRecorder()
	handler.ServeHTTP(session, sessionRequest)
	if session.Code != http.StatusUnauthorized {
		t.Fatalf("tampered session status = %d", session.Code)
	}
}

func TestAuthenticationFailsClosedInECSAndBypassesInLocal_BitsUT(t *testing.T) {
	ecsHandler := New(&fakeStore{}, Config{Environment: "ecs"})
	ecs := httptest.NewRecorder()
	ecsHandler.ServeHTTP(ecs, httptest.NewRequest(http.MethodGet, "/api/logs", nil))
	if ecs.Code != http.StatusServiceUnavailable {
		t.Fatalf("ecs missing auth status = %d", ecs.Code)
	}

	localHandler := New(&fakeStore{}, Config{Environment: "local"})
	local := httptest.NewRecorder()
	localHandler.ServeHTTP(local, httptest.NewRequest(http.MethodGet, "/api/logs", nil))
	if local.Code != http.StatusOK {
		t.Fatalf("local auth bypass status = %d, body=%s", local.Code, local.Body.String())
	}
}

func TestAuthenticationUsesSecureCookieWhenConfigured_BitsUT(t *testing.T) {
	handler := New(&fakeStore{}, Config{
		Environment:   "ecs",
		AuthUsername:  "admin",
		AuthPassword:  "strong-password",
		SessionSecret: "0123456789abcdef0123456789abcdef",
		SecureCookie:  true,
	})
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(
		recorder,
		httptest.NewRequest(http.MethodPost, "/api/auth/login", strings.NewReader(`{"username":"admin","password":"strong-password"}`)),
	)
	if recorder.Code != http.StatusOK {
		t.Fatalf("login status = %d", recorder.Code)
	}
	if cookies := recorder.Result().Cookies(); len(cookies) != 1 || !cookies[0].Secure {
		t.Fatalf("cookies = %+v", cookies)
	}
}
