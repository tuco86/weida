package main

import (
	"context"
	"errors"
	"fmt"

	whttp "git.doodleshnookie.net/tuco86/weida/crates/go/weida/http"
)

func init() { register("http", httpPart) }

// httpPart exercises the HTTP client and server with no peer and no socket:
// a context on its own reactor shared by a client and a server, options
// validated, a URL parsed and a field judged by the library, a status
// classified, requests the library refuses in their ops before they dial
// (the records read through the same archive), and a server nobody bound
// shut down.
func httpPart(ctx context.Context) (string, error) {
	c, err := whttp.NewContext(1)
	if err != nil {
		return "", err
	}
	defer c.Close()
	options := &whttp.ClientOptions{Protocol: whttp.ProtocolHTTP1, MaxIdlePerOrigin: 2}
	if err := options.Validate(); err != nil {
		return "", err
	}
	client, err := whttp.NewClient(c, options)
	if err != nil {
		return "", err
	}
	defer client.Close()
	server, err := whttp.NewServer(c, &whttp.ServerOptions{AcceptQueue: 8})
	if err != nil {
		return "", err
	}
	defer server.Close()

	url, err := whttp.ParseURL("http://127.0.0.1:8080/a?b")
	if err != nil || url.Authority != "127.0.0.1:8080" || url.PathAndQuery != "/a?b" {
		return "", fmt.Errorf("a URL: %+v, %v", url, err)
	}
	var fields whttp.Fields
	if err := fields.Add("bad name", "x"); !errors.Is(err, whttp.ErrEncode) {
		return "", fmt.Errorf("a field name that is no token: %v, want ErrEncode", err)
	}
	if !whttp.StatusNoContent.IsSuccess() || whttp.StatusNotFound.IsSuccess() {
		return "", fmt.Errorf("the classification of a status")
	}
	var refused *whttp.Error
	if _, err := client.Request(ctx, whttp.MethodConnect, "http://127.0.0.1:9/", nil, nil); !errors.As(err, &refused) ||
		refused.Kind != whttp.KindUnsupported || refused.Condition != "CONNECT" {
		return "", fmt.Errorf("CONNECT: %v, want Unsupported naming it", err)
	}
	if _, err := client.Request(ctx, whttp.MethodGet, "ftp://x/", nil, nil); !errors.Is(err, whttp.ErrInvalidURL) {
		return "", fmt.Errorf("an ftp URL: %v, want ErrInvalidURL", err)
	}
	if err := server.Shutdown(ctx); err != nil {
		return "", fmt.Errorf("a server nobody bound: %v", err)
	}
	return whttp.Version(), nil
}
