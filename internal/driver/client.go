package driver

import (
	"bufio"
	"fmt"
	"net"
	"strconv"
)

type Client struct {
	conn   net.Conn
	reader *bufio.Reader
	writer *bufio.Writer
}

func NewClient(addr string) (*Client, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}

	return &Client{
		conn:   conn,
		reader: bufio.NewReader(conn),
		writer: bufio.NewWriter(conn),
	}, nil
}

// Send formats a command into RESP array format and flushes to the network
// Example: Send("SET", "key", "val") -> *3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$3\r\n$3\r\nval\r\n
func (c *Client) Send(args ...string) error {
	// 1. Write the array header (*<len>\r\n)
	c.writer.WriteString("*" + strconv.Itoa(len(args)) + "\r\n")

	// 2. Write each argument as a bulk string ($<len>\r\n<data>\r\n)
	for _, arg := range args {
		c.writer.WriteString("$" + strconv.Itoa(len(arg)) + "\r\n")
		c.writer.WriteString(arg + "\r\n")
	}

	// 3. Flush the buffer to the TCP socket
	return c.writer.Flush()
}

// Recieve reads the first byte and determines the RESP type and returns the result
func (c *Client) Recieve() (interface{}, error) {
	line, err := c.reader.ReadString('\n')
	if err != nil {
		return nil, err
	}

	if len(line) < 3 {
		return nil, fmt.Errorf("invalid RESP response")
	}

	prefix := line[0]
	payload := line[1 : len(line)-2] // strips prefix and \r\n

	switch prefix {
	case '+': // simple string
		return payload, nil

	case '-': // error
		return nil, fmt.Errorf("DB Error: %s", payload)

	case ':': // integer
		return strconv.ParseInt(payload, 10, 64)

	case '$': // Bulk String
		size, _ := strconv.Atoi(payload)
		if size == -1 {
			return nil, nil // Null Bulk String
		}
		// Read the exact number of bytes + \r\n
		data := make([]byte, size+2)
		_, err := c.reader.Read(data)
		return string(data[:size]), err

	default:
		return nil, fmt.Errorf("unknown RESP type: %c", prefix)
	}
}

func (c *Client) Close() error {
	return c.conn.Close()
}
