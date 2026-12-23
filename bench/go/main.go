// The same two routes with net/http, and quic-go for HTTP/3.
package main

import (
	"fmt"
	"net/http"
	"os"
	"strconv"

	"github.com/quic-go/quic-go/http3"
)

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /hello", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Write([]byte("hello"))
	})
	mux.HandleFunc("GET /users/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, _ := strconv.Atoi(r.PathValue("id"))
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		fmt.Fprintf(w, "user %d page %d", id, page)
	})
	address := "127.0.0.1:" + os.Args[2]
	if os.Args[1] == "h1" {
		panic(http.ListenAndServe(address, mux))
	}
	go func() { panic(http.ListenAndServeTLS(address, "cert.pem", "key.pem", mux)) }()
	panic(http3.ListenAndServeQUIC(address, "cert.pem", "key.pem", mux))
}
