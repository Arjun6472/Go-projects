package main

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Entry struct {
	val       string
	expiresAt time.Time
}

type Store struct {
	mu   sync.RWMutex
	data map[string]Entry
	lists map[string][]string
	waiters map[string][]chan string
}

func main() {
	fmt.Println("Logs from your program will appear here!")

	store := &Store{
		data: make(map[string]Entry),
		lists: make(map[string][]string),
		waiters: make(map[string][]chan string),
	}

	l, err := net.Listen("tcp", "0.0.0.0:6379")
	if err != nil {
		fmt.Println("Failed to bind to port 6379")
		os.Exit(1)
	}
	defer l.Close()

	for {
		conn, err := l.Accept()
		if err != nil {
			fmt.Println("Error accepting connection:", err.Error())
			continue
		}
		go handleConn(conn, store)
	}
}

func handleConn(conn net.Conn, store *Store) {
	defer conn.Close()
	reader := bufio.NewReader(conn)

	for {
		args, err := readRESPArray(reader)
		if err != nil {
			if err != io.EOF {
				fmt.Println("Error reading command:", err.Error())
			}
			return
		}
		if len(args) == 0 {
			continue
		}

		cmd := strings.ToUpper(args[0])
		switch cmd {
		case "PING":
			_, _ = conn.Write([]byte("+PONG\r\n"))
		case "ECHO":
			if len(args) < 2 {
				_, _ = conn.Write([]byte("-ERR wrong number of arguments for 'echo' command\r\n"))
				continue
			}
			arg := args[1]
			resp := fmt.Sprintf("$%d\r\n%s\r\n", len(arg), arg)
			_, _ = conn.Write([]byte(resp))
	
	case "RPUSH":
			if len(args) < 3 {
				_, _ = conn.Write([]byte("-ERR wrong number of arguments for 'rpush' command\r\n"))
				continue
			}

			key := args[1]
			length := store.pushRight(key, args[2:]...)
			_, _ = conn.Write([]byte(fmt.Sprintf(":%d\r\n", length)))
	
		case "SET":
			if len(args) < 3 {
				_, _ = conn.Write([]byte("-ERR wrong number of arguments for 'set' command\r\n"))
				continue
			}

			var expiresAt time.Time
			if len(args) >= 5 {
				opt := strings.ToUpper(args[3])
				ttl, err := strconv.Atoi(args[4])
				if err != nil || ttl < 0 {
					_, _ = conn.Write([]byte("-ERR value is not an integer or out of range\r\n"))
					continue
				}
				switch opt {
				case "PX":
					expiresAt = time.Now().Add(time.Duration(ttl) * time.Millisecond)
				case "EX":
					expiresAt = time.Now().Add(time.Duration(ttl) * time.Second)
				default:
					_, _ = conn.Write([]byte("-ERR syntax error\r\n"))
					continue
				}
			}

			store.mu.Lock()
			store.data[args[1]] = Entry{
				val:       args[2],
				expiresAt: expiresAt,
			}
			store.mu.Unlock()
			_, _ = conn.Write([]byte("+OK\r\n"))
			
		case "LRANGE":
			if len(args) < 4 {
				_, _ = conn.Write([]byte("-ERR wrong number of arguments for 'lrange' command\r\n"))
				continue
			}

			start, err1 := strconv.Atoi(args[2])
			stop, err2 := strconv.Atoi(args[3])
			if err1 != nil || err2 != nil {
				_, _ = conn.Write([]byte("-ERR value is not an integer or out of range\r\n"))
				continue
			}

			key := args[1]
			store.mu.RLock()
			list, ok := store.lists[key]
			if !ok || len(list) == 0 {
				store.mu.RUnlock()
				_, _ = conn.Write([]byte("*0\r\n"))
				continue
			}

			n := len(list)
			if start < 0 {
				start = n + start
			}
			if stop < 0 {
				stop = n + stop
			}
			if start < 0 {
				start = 0
			}
			if start >= n || start > stop {
				store.mu.RUnlock()
				_, _ = conn.Write([]byte("*0\r\n"))
				continue
			}
			if stop >= n {
				stop = n - 1
			}

			slice := make([]string, stop-start+1)
			copy(slice, list[start:stop+1])
			store.mu.RUnlock()

			var resp strings.Builder
			fmt.Fprintf(&resp, "*%d\r\n", len(slice))
			for _, item := range slice {
				fmt.Fprintf(&resp, "$%d\r\n%s\r\n", len(item), item)
			}
			_, _ = conn.Write([]byte(resp.String()))
			
		case "LPUSH":
			if len(args) < 3 {
				_, _ = conn.Write([]byte("-ERR wrong number of arguments for 'lpush' command\r\n"))
				continue
			}

			key := args[1]
			store.mu.Lock()
			for _, item := range args[2:] {
				if len(store.waiters[key]) > 0 {
					ch := store.waiters[key][0]
					store.waiters[key] = store.waiters[key][1:]
					if len(store.waiters[key]) == 0 {
						delete(store.waiters, key)
					}
					ch <- item
				} else {
					store.lists[key] = append([]string{item}, store.lists[key]...)
				}
			}
			length := len(store.lists[key])
			store.mu.Unlock()

			_, _ = conn.Write([]byte(fmt.Sprintf(":%d\r\n", length)))
			
		case "LLEN":
			if len(args) < 2 {
				_, _ = conn.Write([]byte("-ERR wrong number of arguments for 'llen' command\r\n"))
				continue
			}

			key := args[1]
			store.mu.RLock()
			length := len(store.lists[key])
			store.mu.RUnlock()

			resp := fmt.Sprintf(":%d\r\n", length)
			_, _ = conn.Write([]byte(resp))
			
		case "LPOP":
			if len(args) < 2 {
				_, _ = conn.Write([]byte("-ERR wrong number of arguments for 'lpop' command\r\n"))
				continue
			}

			hasCount := len(args) >= 3
			count := 1
			if hasCount {
				var err error
				count, err = strconv.Atoi(args[2])
				if err != nil || count < 0 {
					_, _ = conn.Write([]byte("-ERR value is not an integer or out of range\r\n"))
					continue
				}
			}

			key := args[1]
			store.mu.Lock()
			list, ok := store.lists[key]
			if !ok || len(list) == 0 {
				store.mu.Unlock()
				_, _ = conn.Write([]byte("$-1\r\n"))
				continue
			}

			if !hasCount {
				val := list[0]
				if len(list) == 1 {
					delete(store.lists, key)
				} else {
					store.lists[key] = list[1:]
				}
				store.mu.Unlock()

				resp := fmt.Sprintf("$%d\r\n%s\r\n", len(val), val)
				_, _ = conn.Write([]byte(resp))
				continue
			}

			if count > len(list) {
				count = len(list)
			}
			popped := make([]string, count)
			copy(popped, list[:count])

			if count == len(list) {
				delete(store.lists, key)
			} else {
				store.lists[key] = list[count:]
			}
			store.mu.Unlock()

			var resp strings.Builder
			fmt.Fprintf(&resp, "*%d\r\n", len(popped))
			for _, item := range popped {
				fmt.Fprintf(&resp, "$%d\r\n%s\r\n", len(item), item)
			}
			_, _ = conn.Write([]byte(resp.String()))
			
		case "BLPOP":
			if len(args) < 3 {
				_, _ = conn.Write([]byte("-ERR wrong number of arguments for 'blpop' command\r\n"))
				continue
			}

			key := args[1]
			timeoutSec, err := strconv.ParseFloat(args[2], 64)
			if err != nil || timeoutSec < 0 {
				_, _ = conn.Write([]byte("-ERR timeout is not a float or out of range\r\n"))
				continue
			}

			store.mu.Lock()
			if list := store.lists[key]; len(list) > 0 {
				val := list[0]
				if len(list) == 1 {
					delete(store.lists, key)
				} else {
					store.lists[key] = list[1:]
				}
				store.mu.Unlock()

				resp := fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(key), key, len(val), val)
				_, _ = conn.Write([]byte(resp))
				continue
			}

			ch := make(chan string, 1)
			store.waiters[key] = append(store.waiters[key], ch)
			store.mu.Unlock()

			if timeoutSec == 0 {
				val := <-ch
				resp := fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(key), key, len(val), val)
				_, _ = conn.Write([]byte(resp))
				continue
			}

			timer := time.NewTimer(time.Duration(timeoutSec * float64(time.Second)))
			select {
			case val := <-ch:
				timer.Stop()
				resp := fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(key), key, len(val), val)
				_, _ = conn.Write([]byte(resp))
			case <-timer.C:
				store.removeWaiter(key, ch)
				// Race guard: a pusher may have sent into ch right before we removed it.
				select {
				case val := <-ch:
					resp := fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(key), key, len(val), val)
					_, _ = conn.Write([]byte(resp))
				default:
					_, _ = conn.Write([]byte("*-1\r\n"))
				}
			}
		
		case "GET":
			if len(args) < 2 {
				_, _ = conn.Write([]byte("-ERR wrong number of arguments for 'get' command\r\n"))
				continue
			}

			store.mu.Lock()
			entry, ok := store.data[args[1]]
			if !ok {
				store.mu.Unlock()
				_, _ = conn.Write([]byte("$-1\r\n"))
				continue
			}
			if !entry.expiresAt.IsZero() && time.Now().After(entry.expiresAt) {
				delete(store.data, args[1])
				store.mu.Unlock()
				_, _ = conn.Write([]byte("$-1\r\n"))
				continue
			}
			val := entry.val
			store.mu.Unlock()

			resp := fmt.Sprintf("$%d\r\n%s\r\n", len(val), val)
			_, _ = conn.Write([]byte(resp))
		default:
			_, _ = conn.Write([]byte("-ERR unknown command\r\n"))
		}
	}
}

func readRESPArray(r *bufio.Reader) ([]string, error) {
	line, err := readCRLF(r)
	if err != nil {
		return nil, err
	}
	if len(line) == 0 || line[0] != '*' {
		return nil, fmt.Errorf("expected RESP array, got %q", line)
	}

	count, err := strconv.Atoi(line[1:])
	if err != nil || count < 0 {
		return nil, fmt.Errorf("invalid array length %q", line)
	}

	args := make([]string, 0, count)
	for i := 0; i < count; i++ {
		bulkHeader, err := readCRLF(r)
		if err != nil {
			return nil, err
		}
		if len(bulkHeader) == 0 || bulkHeader[0] != '$' {
			return nil, fmt.Errorf("expected bulk string, got %q", bulkHeader)
		}

		size, err := strconv.Atoi(bulkHeader[1:])
		if err != nil || size < 0 {
			return nil, fmt.Errorf("invalid bulk length %q", bulkHeader)
		}

		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:size]))
	}
	return args, nil
}

func (s *Store) pushRight(key string, items ...string) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	delivered := 0
	for _, item := range items {
		if len(s.waiters[key]) > 0 {
			ch := s.waiters[key][0]
			s.waiters[key] = s.waiters[key][1:]
			if len(s.waiters[key]) == 0 {
				delete(s.waiters, key)
			}
			ch <- item
			delivered++
		} else {
			s.lists[key] = append(s.lists[key], item)
		}
	}
	return len(s.lists[key]) + delivered
}

func (s *Store) removeWaiter(key string, target chan string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	queue := s.waiters[key]
	for i, ch := range queue {
		if ch == target {
			queue = append(queue[:i], queue[i+1:]...)
			if len(queue) == 0 {
				delete(s.waiters, key)
			} else {
				s.waiters[key] = queue
			}
			return
		}
	}
}

func readCRLF(r *bufio.Reader) (string, error) {
	s, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(s, "\r\n"), nil
}
