package util

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type spyReadCloser struct {
	io.Reader
	closed bool
}

func (s *spyReadCloser) Close() error {
	s.closed = true
	return nil
}

type errReader struct {
	err error
}

func (e errReader) Read([]byte) (int, error) {
	return 0, e.err
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestHTTPGetStatus(t *testing.T) {
	t.Run("closes body on 200 OK", func(t *testing.T) {
		body := &spyReadCloser{Reader: strings.NewReader("ok")}
		client := &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       body,
				}, nil
			}),
		}

		status, err := HTTPGetStatus(client, "http://127.0.0.1:8080/control/restart")
		require.NoError(t, err)
		assert.Equal(t, http.StatusOK, status)
		assert.True(t, body.closed, "expected response body to be closed")
	})

	t.Run("closes body on non-200 status", func(t *testing.T) {
		body := &spyReadCloser{Reader: strings.NewReader("internal error")}
		client := &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusInternalServerError,
					Body:       body,
				}, nil
			}),
		}

		status, err := HTTPGetStatus(client, "http://127.0.0.1:8080/control/pause")
		require.NoError(t, err)
		assert.Equal(t, http.StatusInternalServerError, status)
		assert.True(t, body.closed, "expected response body to be closed")
	})

	t.Run("returns error on request failure", func(t *testing.T) {
		client := &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				return nil, errors.New("connection refused")
			}),
		}

		status, err := HTTPGetStatus(client, "http://127.0.0.1:8080/control/shutdown")
		require.Error(t, err)
		assert.Equal(t, 0, status)
	})
}

func TestHTTPGetBody(t *testing.T) {
	t.Run("reads and closes body on 200 OK", func(t *testing.T) {
		body := &spyReadCloser{Reader: strings.NewReader("/tmp/eds.log")}
		client := &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       body,
				}, nil
			}),
		}

		status, data, err := HTTPGetBody(client, "http://127.0.0.1:8080/control/logfile")
		require.NoError(t, err)
		assert.Equal(t, http.StatusOK, status)
		assert.Equal(t, []byte("/tmp/eds.log"), data)
		assert.True(t, body.closed, "expected response body to be closed")
	})

	t.Run("closes body on non-200 status", func(t *testing.T) {
		body := &spyReadCloser{Reader: strings.NewReader("unavailable")}
		client := &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusServiceUnavailable,
					Body:       body,
				}, nil
			}),
		}

		status, data, err := HTTPGetBody(client, "http://127.0.0.1:8080/control/logfile")
		require.NoError(t, err)
		assert.Equal(t, http.StatusServiceUnavailable, status)
		assert.Nil(t, data)
		assert.True(t, body.closed, "expected response body to be closed")
	})

	t.Run("closes body on read error", func(t *testing.T) {
		body := &spyReadCloser{Reader: errReader{err: errors.New("read failed")}}
		client := &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       body,
				}, nil
			}),
		}

		status, data, err := HTTPGetBody(client, "http://127.0.0.1:8080/control/logfile")
		require.Error(t, err)
		assert.Equal(t, http.StatusOK, status)
		assert.Nil(t, data)
		assert.True(t, body.closed, "expected response body to be closed")
	})

	t.Run("returns error on request failure", func(t *testing.T) {
		client := &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				return nil, errors.New("connection refused")
			}),
		}

		status, data, err := HTTPGetBody(client, "http://127.0.0.1:8080/control/logfile")
		require.Error(t, err)
		assert.Equal(t, 0, status)
		assert.Nil(t, data)
	})
}
