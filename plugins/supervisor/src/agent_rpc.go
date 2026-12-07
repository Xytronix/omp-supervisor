package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"strconv"
	"sync"
)

type rpcWireError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *rpcWireError) Error() string {
	if len(e.Data) > 0 && string(e.Data) != "null" {
		return fmt.Sprintf("%s (code %d): %s", e.Message, e.Code, boundedMetadata(string(e.Data), 400))
	}
	return fmt.Sprintf("%s (code %d)", e.Message, e.Code)
}

const (
	rpcMethodNotFound = -32601
	rpcInvalidParams  = -32602
)

func rpcIsMethodNotFound(err error) bool {
	var w *rpcWireError
	return errors.As(err, &w) && w.Code == rpcMethodNotFound
}

var errRPCClosed = errors.New("agent connection closed")

type rpcReply struct {
	result json.RawMessage
	err    error
}

type agentRPCEnvelope struct {
	ID     json.RawMessage `json:"id,omitempty"`
	Method string          `json:"method,omitempty"`
	Params json.RawMessage `json:"params,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *rpcWireError   `json:"error,omitempty"`
}

type lineRPC struct {
	w         io.Writer
	tagged    bool
	onRequest func(method string, params json.RawMessage) (any, *rpcWireError)
	onNotify  func(method string, params json.RawMessage)

	wmu     sync.Mutex
	mu      sync.Mutex
	nextID  int64
	pending map[string]chan rpcReply
	err     error
	done    chan struct{}
}

func newLineRPC(r io.Reader, w io.Writer, tagged bool, onRequest func(string, json.RawMessage) (any, *rpcWireError), onNotify func(string, json.RawMessage)) *lineRPC {
	c := &lineRPC{w: w, tagged: tagged, onRequest: onRequest, onNotify: onNotify, pending: map[string]chan rpcReply{}, done: make(chan struct{})}
	go c.readLoop(r)
	return c
}

func (c *lineRPC) Done() <-chan struct{} { return c.done }

func (c *lineRPC) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

func (c *lineRPC) write(msg map[string]any) error {
	if c.tagged {
		msg["jsonrpc"] = "2.0"
	}
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	c.wmu.Lock()
	defer c.wmu.Unlock()
	select {
	case <-c.done:
		return errRPCClosed
	default:
	}
	_, err = c.w.Write(data)
	return err
}

func (c *lineRPC) call(ctx context.Context, method string, params any, out any) error {
	c.mu.Lock()
	if c.err != nil {
		err := c.err
		c.mu.Unlock()
		return err
	}
	c.nextID++
	id := c.nextID
	key := strconv.FormatInt(id, 10)
	ch := make(chan rpcReply, 1)
	c.pending[key] = ch
	c.mu.Unlock()
	msg := map[string]any{"id": id, "method": method}
	if params != nil {
		msg["params"] = params
	}
	if err := c.write(msg); err != nil {
		c.mu.Lock()
		delete(c.pending, key)
		c.mu.Unlock()
		return fmt.Errorf("%s: %w", method, err)
	}
	select {
	case rep := <-ch:
		if rep.err != nil {
			return fmt.Errorf("%s: %w", method, rep.err)
		}
		if out != nil && len(rep.result) > 0 {
			if err := json.Unmarshal(rep.result, out); err != nil {
				return fmt.Errorf("%s: decode result: %w", method, err)
			}
		}
		return nil
	case <-ctx.Done():
		c.mu.Lock()
		delete(c.pending, key)
		c.mu.Unlock()
		return fmt.Errorf("%s: %w", method, ctx.Err())
	}
}

func (c *lineRPC) notify(method string, params any) error {
	msg := map[string]any{"method": method}
	if params != nil {
		msg["params"] = params
	}
	return c.write(msg)
}

func (c *lineRPC) readLoop(r io.Reader) {
	br := bufio.NewReaderSize(r, 64*1024)
	var readErr error
	for {
		line, err := br.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			c.dispatch(line)
		}
		if err != nil {
			readErr = err
			break
		}
	}
	if errors.Is(readErr, io.EOF) {
		readErr = errRPCClosed
	} else {
		readErr = fmt.Errorf("%w: %v", errRPCClosed, readErr)
	}
	c.mu.Lock()
	c.err = readErr
	pending := c.pending
	c.pending = map[string]chan rpcReply{}
	c.mu.Unlock()
	for _, ch := range pending {
		ch <- rpcReply{err: readErr}
	}
	close(c.done)
}

func (c *lineRPC) dispatch(line []byte) {
	var env agentRPCEnvelope
	if err := json.Unmarshal(line, &env); err != nil {
		log.Printf("agent rpc: skipped non-JSON line: %s", boundedMetadata(string(bytes.TrimSpace(line)), 200))
		return
	}
	hasID := len(env.ID) > 0 && string(env.ID) != "null"
	switch {
	case env.Method != "" && hasID:
		go c.answer(env.ID, env.Method, env.Params)
	case env.Method != "":
		if c.onNotify != nil {
			c.onNotify(env.Method, env.Params)
		}
	case hasID:
		key := string(env.ID)
		if s, err := strconv.Unquote(key); err == nil {
			key = s
		}
		c.mu.Lock()
		ch := c.pending[key]
		delete(c.pending, key)
		c.mu.Unlock()
		if ch == nil {
			return
		}
		if env.Error != nil {
			ch <- rpcReply{err: env.Error}
			return
		}
		ch <- rpcReply{result: env.Result}
	}
}

func (c *lineRPC) answer(id json.RawMessage, method string, params json.RawMessage) {
	var result any
	var rerr *rpcWireError
	if c.onRequest != nil {
		result, rerr = c.onRequest(method, params)
	} else {
		rerr = &rpcWireError{Code: rpcMethodNotFound, Message: "method not found: " + method}
	}
	msg := map[string]any{"id": id}
	if rerr != nil {
		msg["error"] = rerr
	} else {
		if result == nil {
			result = map[string]any{}
		}
		msg["result"] = result
	}
	if err := c.write(msg); err != nil && !errors.Is(err, errRPCClosed) {
		log.Printf("agent rpc: answer %s: %v", method, err)
	}
}
