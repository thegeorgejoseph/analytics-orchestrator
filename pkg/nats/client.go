package nats

import (
	"fmt"
	"log"

	nats "github.com/nats-io/nats.go"
)

type Client struct {
	Conn *nats.Conn
	done chan struct{}
}

func NewClient(url string) (*Client, error) {
	if url == "" {
		url = nats.DefaultURL
	}

	nc, err := nats.Connect(url)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to NATS: %w", err)
	}

	log.Printf("Connected to NATS server at %s", url)

	return &Client{
		Conn: nc,
		done: make(chan struct{}),
	}, nil
}

func (c *Client) Subscribe(subject string, handler nats.MsgHandler) error {
	_, err := c.Conn.Subscribe(subject, handler)
	if err != nil {
		return fmt.Errorf("failed to subscribe to %s: %w", subject, err)
	}
	log.Printf("Subscribed to subject: %s", subject)
	return nil
}

func (c *Client) Wait() {
	<-c.done
}

func (c *Client) Stop() {
	log.Println("Shutting down NATS client...")
	close(c.done)
	c.Conn.Close()
	log.Println("NATS client stopped")
}
