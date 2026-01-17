package main

import (
	"context"
	"crypto/sha3"
	"encoding/hex"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"sync"
	"time"
)

// Token представляет сообщение, передаваемое между узлами
type Token struct {
	Data         string
	ReceiverHash string
	TTL          int
	SenderID     int
	OriginalTTL  int
}

// Node представляет узел в кольце TokenRing
type Node struct {
	ID        int
	IDHash    string
	Input     chan Token
	Output    chan Token
	NodeCount int
	wg        *sync.WaitGroup
	ctx       context.Context
}

// calculateHash вычисляет SHA3-256 хэш от идентификатора узла
func calculateHash(id int) string {
	hash := sha3.New256()
	hash.Write([]byte(strconv.Itoa(id)))
	return hex.EncodeToString(hash.Sum(nil))
}

// Run запускает узел для обработки токенов
func (n *Node) Run() {
	defer n.wg.Done()

	for {
		select {
		case <-n.ctx.Done():
			return
		case token, ok := <-n.Input:
			if !ok {
				return
			}

			select {
			case <-n.ctx.Done():
				return
			default:
			}

			if token.TTL <= 0 {
				fmt.Printf("[Узел %d] Токен от узла %d истёк (TTL=0). Данные: '%s'. Токен удалён.\n",
					n.ID, token.SenderID, token.Data)
				continue
			}

			if n.IDHash == token.ReceiverHash {
				fmt.Printf("[Узел %d] Получил токен от узла %d. Данные: '%s'. TTL: %d/%d\n",
					n.ID, token.SenderID, token.Data, token.TTL, token.OriginalTTL)

				time.Sleep(100 * time.Millisecond)
				n.sendNewToken()
			} else {
				fmt.Printf("[Узел %d] Пересылка токена от узла %d к узлу с хэшом %s... TTL: %d/%d\n",
					n.ID, token.SenderID, token.ReceiverHash[:8]+"...", token.TTL, token.OriginalTTL)

				token.TTL--
				select {
				case n.Output <- token:
				case <-n.ctx.Done():
					return
				}
			}
		}
	}
}

// sendNewToken генерирует и отправляет новый токен произвольному узлу
func (n *Node) sendNewToken() {
	var receiverID int
	for {
		receiverID = rand.Intn(n.NodeCount)
		if receiverID != n.ID {
			break
		}
	}

	receiverHash := calculateHash(receiverID)
	ttl := rand.Intn(n.NodeCount*2) + n.NodeCount

	messages := []string{
		"Привет!",
		"Как дела?",
		"Передаю данные",
		"Тестовое сообщение",
		"Ping",
		"Информация",
		"Запрос данных",
		"Ответ",
	}
	data := messages[rand.Intn(len(messages))]

	token := Token{
		Data:         data,
		ReceiverHash: receiverHash,
		TTL:          ttl,
		SenderID:     n.ID,
		OriginalTTL:  ttl,
	}

	fmt.Printf("[Узел %d] Отправляю новый токен для узла %d. Данные: '%s'. TTL: %d\n",
		n.ID, receiverID, data, ttl)

	select {
	case n.Output <- token:
	case <-n.ctx.Done():
		return
	}
}

func main() {
	if len(os.Args) < 2 {
		fmt.Println("Использование: go run main.go <количество_узлов>")
		fmt.Println("Пример: go run main.go 5")
		os.Exit(1)
	}

	nodeCount, err := strconv.Atoi(os.Args[1])
	if err != nil || nodeCount < 2 {
		fmt.Println("Ошибка: количество узлов должно быть числом >= 2")
		os.Exit(1)
	}

	fmt.Printf("Количество узлов: %d\n\n", nodeCount)

	rand.Seed(time.Now().UnixNano())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	channels := make([]chan Token, nodeCount)
	for i := 0; i < nodeCount; i++ {
		channels[i] = make(chan Token, 10)
	}

	nodes := make([]*Node, nodeCount)
	var wg sync.WaitGroup

	for i := 0; i < nodeCount; i++ {
		nodes[i] = &Node{
			ID:        i,
			IDHash:    calculateHash(i),
			Input:     channels[i],
			Output:    channels[(i+1)%nodeCount],
			NodeCount: nodeCount,
			wg:        &wg,
			ctx:       ctx,
		}
		fmt.Printf("Узел %d создан. Хэш: %s\n", i, nodes[i].IDHash[:16]+"...")
	}

	fmt.Println()

	for i := 0; i < nodeCount; i++ {
		wg.Add(1)
		go nodes[i].Run()
	}

	time.Sleep(100 * time.Millisecond)

	receiverID := 1

	firstToken := Token{
		Data:         "Первое сообщение от главного потока",
		ReceiverHash: calculateHash(receiverID),
		TTL:          nodeCount * 2,
		SenderID:     -1,
		OriginalTTL:  nodeCount * 2,
	}

	fmt.Printf("[Главный поток] Отправляю первый токен для узла %d. Данные: '%s'. TTL: %d\n\n",
		receiverID, firstToken.Data, firstToken.TTL)

	channels[0] <- firstToken

	time.Sleep(5 * time.Second)

	cancel()

	wg.Wait()

	for i := 0; i < nodeCount; i++ {
		close(channels[i])
	}

	fmt.Println("Все узлы завершили работу.")
}
