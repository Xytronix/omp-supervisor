package main

import (
	"context"
	"fmt"
	"sync"
	"time"
)

type ompVendorLogin struct {
	provider string
	credType string
}

var ompVendorLogins = map[string]ompVendorLogin{
	"devin":         {provider: "devin", credType: brokerCredOAuth},
	"factory":       {provider: "factory-droid", credType: brokerCredOAuth},
	"kimi-agents":   {provider: "moonshot", credType: brokerCredAPIKey},
	"gemini-agents": {provider: "google", credType: brokerCredAPIKey},
	"antigravity":   {provider: "google-antigravity", credType: brokerCredOAuth},
}

type ompLogin struct {
	broker  *brokerSource
	credID  int64
	account string

	mu sync.Mutex

	cache map[int64]ompCachedLogin
}

type ompCachedLogin struct {
	cred brokerCredential
	at   time.Time
}

const ompLoginCacheTTL = 30 * time.Second

func newOmpLogin(kind string, options map[string]any) (*ompLogin, error) {
	m, ok := ompVendorLogins[kind]
	if !ok || (options == nil && m.credType == brokerCredOAuth) {
		return nil, nil
	}
	broker := newBrokerSource(m.provider, options)
	broker.credType = m.credType
	if !broker.configured() {
		return nil, nil
	}
	id, account, err := brokerCredentialOption(nil, options)
	if err != nil {
		return nil, err
	}
	if options == nil && !broker.hasLogin() {
		return nil, nil
	}
	return &ompLogin{broker: broker, credID: id, account: account}, nil
}

func ompLoginHint(kind string) string {
	m, ok := ompVendorLogins[kind]
	if !ok {
		return ""
	}
	noun := "login"
	if m.credType == brokerCredAPIKey {
		noun = "API key"
	}
	return fmt.Sprintf(", or keep an omp %s %s in the omp auth broker", m.provider, noun)
}

type ompLoginPinKey struct{}

func withOmpLogin(ctx context.Context, id int64) context.Context {
	if id == 0 {
		return ctx
	}
	return context.WithValue(ctx, ompLoginPinKey{}, id)
}

func pinnedOmpLogin(ctx context.Context) int64 {
	id, _ := ctx.Value(ompLoginPinKey{}).(int64)
	return id
}

func (l *ompLogin) pin(ctx context.Context, args map[string]any) (context.Context, int64, error) {
	if l == nil {
		return ctx, 0, nil
	}
	id, account, err := brokerCredentialOption(args, nil)
	if err != nil {
		return ctx, 0, err
	}
	if id == 0 && account == "" {
		id, account = l.credID, l.account
	}
	c, err := l.broker.access(ctx, id, account)
	if err != nil {
		return ctx, 0, err
	}
	l.remember(c)
	return withOmpLogin(ctx, c.ID), c.ID, nil
}

func (l *ompLogin) credential(ctx context.Context) (brokerCredential, error) {
	id := pinnedOmpLogin(ctx)
	if id == 0 {
		return l.broker.access(ctx, l.credID, l.account)
	}
	now := l.broker.now()
	l.mu.Lock()
	hit, ok := l.cache[id]
	l.mu.Unlock()
	if ok && now.Sub(hit.at) < ompLoginCacheTTL && (hit.cred.Expires == 0 || hit.cred.Expires > now.Add(l.broker.skew).UnixMilli()) {
		return hit.cred, nil
	}
	c, err := l.broker.access(ctx, id, "")
	if err != nil {
		return brokerCredential{}, err
	}
	l.remember(c)
	return c, nil
}

func (l *ompLogin) remember(c brokerCredential) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.cache == nil {
		l.cache = map[int64]ompCachedLogin{}
	}
	l.cache[c.ID] = ompCachedLogin{cred: c, at: l.broker.now()}
}

// recover asks the broker for a fresh token after the vendor rejected the job's login.
func (l *ompLogin) recover(ctx context.Context) error {
	id := pinnedOmpLogin(ctx)
	if id == 0 {
		c, err := l.broker.access(ctx, l.credID, l.account)
		if err != nil {
			return err
		}
		id = c.ID
	}
	c, err := l.broker.refresh(ctx, id, true)
	if err != nil {
		return err
	}
	l.remember(c)
	return nil
}

func (l *ompLogin) accounts(ctx context.Context) ([]map[string]any, error) {
	creds, err := l.broker.credentials(ctx)
	if err != nil {
		return nil, err
	}
	now := time.Now().UnixMilli()
	out := make([]map[string]any, 0, len(creds))
	for _, c := range creds {
		out = append(out, map[string]any{"credential_id": c.ID, "email": c.Email, "account_id": c.AccountID, "blocked": c.BlockedTill > now})
	}
	return out, nil
}

type ompLoginBacked interface {
	usesOmpLogin() bool
}
