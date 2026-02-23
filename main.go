package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

type UrlLoad struct {
	url    string
	status string
	body   io.Reader
}

// fetch from url
func worker(id int, jobs <-chan UrlLoad, results chan<- UrlLoad, wg *sync.WaitGroup) {
	defer wg.Done()

	for v := range jobs {
		fmt.Printf("worker %v started fectching from %v\n", id, v)
		server := http.Client{Timeout: time.Minute}
		res, err := server.Get(v.url)

		if err != nil {
			fmt.Printf("worker %d error fetching %s: %v\n", id, v.url, err)
			continue
		}

		results <- UrlLoad{
			url:    v.url,
			status: res.Status,
			body:   res.Body,
		}

		res.Body.Close()
	}

}

func main() {
	urlLoads := []UrlLoad{
		{
			url:    "https://www.google.com",
			status: "",
			body:   bytes.NewReader([]byte("")),
		},
		{
			url:    "https://www.github.com",
			status: "",
			body:   bytes.NewReader([]byte("")),
		},
		{
			url:    "https://www.stackoverflow.com",
			status: "",
			body:   bytes.NewReader([]byte("")),
		},
		{
			url:    "https://www.reddit.com",
			status: "",
			body:   bytes.NewReader([]byte("")),
		},
		{
			url:    "https://www.twitter.com",
			status: "",
			body:   bytes.NewReader([]byte("")),
		},
		{
			url:    "https://www.linkedin.com",
			status: "",
			body:   bytes.NewReader([]byte("")),
		},
		{
			url:    "https://www.youtube.com",
			status: "",
			body:   bytes.NewReader([]byte("")),
		},
		{
			url:    "https://www.facebook.com",
			status: "",
			body:   bytes.NewReader([]byte("")),
		},
		{
			url:    "https://www.amazon.com",
			status: "",
			body:   bytes.NewReader([]byte("")),
		},
		{
			url:    "https://www.netflix.com",
			status: "",
			body:   bytes.NewReader([]byte("")),
		},
		{
			url:    "https://www.medium.com",
			status: "",
			body:   bytes.NewReader([]byte("")),
		},
		{
			url:    "https://www.wikipedia.org",
			status: "",
			body:   bytes.NewReader([]byte("")),
		},
		{
			url:    "https://www.imdb.com",
			status: "",
			body:   bytes.NewReader([]byte("")),
		},
		{
			url:    "https://www.spotify.com",
			status: "",
			body:   bytes.NewReader([]byte("")),
		},
		{
			url:    "https://www.dropbox.com",
			status: "",
			body:   bytes.NewReader([]byte("")),
		},
		{
			url:    "https://www.slack.com",
			status: "",
			body:   bytes.NewReader([]byte("")),
		},
		{
			url:    "https://www.atlassian.com",
			status: "",
			body:   bytes.NewReader([]byte("")),
		},
		{
			url:    "https://www.cloudflare.com",
			status: "",
			body:   bytes.NewReader([]byte("")),
		},
		{
			url:    "https://www.heroku.com",
			status: "",
			body:   bytes.NewReader([]byte("")),
		},
		{
			url:    "https://www.digitalocean.com",
			status: "",
			body:   bytes.NewReader([]byte("")),
		},
	}

	numOfWorkers := 10
	wg := sync.WaitGroup{}

	jobs := make(chan UrlLoad, len(urlLoads)+1)
	results := make(chan UrlLoad, len(urlLoads)+1)

	for x := 0; x < numOfWorkers; x++ {
		wg.Add(1)
		go worker(x, jobs, results, &wg)
	}

	for _, v := range urlLoads {
		jobs <- v
	}

	close(jobs)

	go func() {
		wg.Wait()
		close(results)
	}()

	for v := range results {
		fmt.Println(json.NewDecoder(v.body), v.status, v.url)
	}

}
