package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"sync"
	"time"
)

// 流缓存：存储 RTMP 推流的 FLV 数据（key: 流路径，如 "live/test"）
var streamCache = struct {
	sync.RWMutex
	data map[string]*bytes.Buffer // 缓存 FLV 数据
	seq  map[string]uint32        // 序列号（避免重复发送）
}{}

// 初始化 FLV 文件头（FLV 格式必须包含的头部信息）
var flvHeader = []byte{
	0x46, 0x4C, 0x56, // "FLV" 标识
	0x01,                   // 版本号
	0x05,                   // 标志位（0x05 = 视频+音频）
	0x00, 0x00, 0x00, 0x09, // 头部长度（9 字节）
}

func init() {
	// 初始化缓存结构
	streamCache.data = make(map[string]*bytes.Buffer)
	streamCache.seq = make(map[string]uint32)
}

func main() {
	// 1. 启动 RTMP 服务（接收推流）
	go startRTMPServer()

	// 2. 启动 HTTP 服务（提供 HTTP-FLV 拉流）
	startHTTPServer()
}

// ------------------------------
// RTMP 服务：接收推流并缓存数据（优化版）
// ------------------------------
func startRTMPServer() {
	// 监听 RTMP 默认端口 1935
	listener, err := net.Listen("tcp", "0.0.0.0:1935")
	if err != nil {
		log.Fatalf("RTMP 监听失败: %v", err)
	}
	defer listener.Close()
	log.Println("RTMP 服务已启动，监听端口 1935（推流地址：rtmp://localhost:1935/live/test）")

	for {
		// 接受新的 RTMP 连接
		conn, err := listener.Accept()
		if err != nil {
			log.Printf("RTMP 接受连接失败: %v", err)
			continue
		}
		go handleRTMPConn(conn)
	}
}

// 处理单个 RTMP 连接（优化版）
func handleRTMPConn(conn net.Conn) {
	defer conn.Close()
	clientAddr := conn.RemoteAddr().String()
	log.Printf("新的 RTMP 连接: %s", clientAddr)

	// 改进的 RTMP 握手处理
	if !performRTMPHandshake(conn, clientAddr) {
		return
	}

	log.Printf("RTMP 握手成功，等待推流命令（客户端：%s）", clientAddr)

	// 简化的 AMF 协议解析
	streamPath := "live/test"

	// 初始化该流的缓存
	streamCache.Lock()
	streamCache.data[streamPath] = bytes.NewBuffer(flvHeader)
	streamCache.seq[streamPath] = 0
	streamCache.Unlock()

	log.Printf("开始接收流数据，流路径: %s（客户端：%s）", streamPath, clientAddr)

	// 处理 RTMP 数据包（优化版）
	handleRTMPData(conn, streamPath, clientAddr)

	// 连接关闭时清理缓存
	streamCache.Lock()
	delete(streamCache.data, streamPath)
	delete(streamCache.seq, streamPath)
	streamCache.Unlock()
	log.Printf("RTMP 连接已关闭: %s（流 %s）", clientAddr, streamPath)
}

// 执行RTMP握手（优化版）
func performRTMPHandshake(conn net.Conn, clientAddr string) bool {
	// 1. 读取 C0
	c0 := make([]byte, 1)
	n, err := conn.Read(c0)
	if err != nil || n != 1 || c0[0] != 0x03 {
		log.Printf("RTMP 读取 C0 失败: %v（客户端：%s）", err, clientAddr)
		return false
	}

	// 2. 读取 C1
	c1 := make([]byte, 1536)
	n, err = readFull(conn, c1)
	if err != nil || n != 1536 {
		log.Printf("RTMP 读取 C1 失败: %v（客户端：%s）", err, clientAddr)
		return false
	}

	// 3. 发送 S0+S1
	s0s1 := make([]byte, 1537)
	s0s1[0] = 0x03     // S0 版本号必须为3
	copy(s0s1[1:], c1) // 使用 C1 作为 S1
	_, err = conn.Write(s0s1)
	if err != nil {
		log.Printf("RTMP 发送 S0+S1 失败: %v（客户端：%s）", err, clientAddr)
		return false
	}

	// 4. 发送 S2
	s2 := make([]byte, 1536)
	copy(s2, c1)
	_, err = conn.Write(s2)
	if err != nil {
		log.Printf("RTMP 发送 S2 失败: %v（客户端：%s）", err, clientAddr)
		return false
	}

	// 5. 读取 C2（带超时处理）
	c2 := make([]byte, 1536)
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	n, err = readFull(conn, c2)
	conn.SetReadDeadline(time.Time{})
	if err != nil || n != 1536 {
		log.Printf("RTMP 读取 C2 失败: %v（客户端：%s）", err, clientAddr)
		return false
	}

	return true
}

// 处理 RTMP 数据包（优化版）
func handleRTMPData(conn net.Conn, streamPath, clientAddr string) {
	// 设置读取超时，避免连接一直挂起
	conn.SetReadDeadline(time.Now().Add(30 * time.Second))
	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)

	// 发送必要的RTMP控制消息
	sendRTMPControlMessages(conn, w)

	log.Printf("等待客户端发送连接命令（客户端：%s）", clientAddr)

	// 启动心跳协程
	go sendRTMPHeartbeat(conn, clientAddr)

	// 消息处理循环
	for {
		// 读取RTMP消息
		messageData, err := readRTMPMessage(r)
		if err != nil {
			if err != io.EOF {
				log.Printf("RTMP 读取消息失败: %v（客户端：%s）", err, clientAddr)
			} else {
				log.Printf("客户端主动断开连接（客户端：%s）", clientAddr)
			}
			break
		}

		// 重置超时
		conn.SetReadDeadline(time.Now().Add(30 * time.Second))

		// 处理消息
		if len(messageData) > 0 {
			processRTMPMessage(conn, w, messageData, streamPath)
		}
	}
}

// 发送RTMP控制消息
func sendRTMPControlMessages(conn net.Conn, w *bufio.Writer) {
	// 发送窗口确认大小
	windowAckSize := createWindowAckSizeMessage(2500000)
	w.Write(windowAckSize)

	// 发送带宽控制
	setPeerBandwidth := createSetPeerBandwidthMessage(2500000, 2)
	w.Write(setPeerBandwidth)

	// 发送chunk大小设置
	setChunkSize := createSetChunkSizeMessage(4096)
	w.Write(setChunkSize)

	w.Flush()
}

// 发送RTMP心跳
func sendRTMPHeartbeat(conn net.Conn, clientAddr string) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		// 检查连接是否仍然有效
		if _, err := conn.Write([]byte{0x00}); err != nil {
			log.Printf("心跳检测失败，客户端可能已断开: %v（客户端：%s）", err, clientAddr)
			return
		}
	}
}

// 处理RTMP消息
func processRTMPMessage(conn net.Conn, w *bufio.Writer, messageData []byte, streamPath string) {
	// 简化处理：将消息数据转换为FLV格式
	if len(messageData) > 0 {
		currentTime := uint32(time.Now().UnixNano() / 1000000)

		// 根据消息类型创建FLV标签（简化处理，默认作为视频数据）
		flvTag := createFlvTag(9, messageData, currentTime)

		// 写入缓存
		streamCache.Lock()
		if buf, ok := streamCache.data[streamPath]; ok {
			buf.Write(flvTag)
		}
		streamCache.Unlock()
	}
}

// 创建窗口确认大小消息
func createWindowAckSizeMessage(size uint32) []byte {
	msg := make([]byte, 16)
	msg[0] = 0x02 // chunk stream ID
	msg[1] = 0x00
	msg[2] = 0x00
	msg[3] = 0x04 // 消息长度
	msg[4] = 0x00
	msg[5] = 0x00
	msg[6] = 0x00
	msg[7] = 0x00 // 时间戳
	msg[8] = 0x00
	msg[9] = 0x00
	msg[10] = 0x00 // 消息流ID
	binary.BigEndian.PutUint32(msg[11:], size)
	return msg
}

// 创建带宽控制消息
func createSetPeerBandwidthMessage(size uint32, limitType byte) []byte {
	msg := make([]byte, 17)
	msg[0] = 0x02 // chunk stream ID
	msg[1] = 0x00
	msg[2] = 0x00
	msg[3] = 0x05 // 消息长度
	msg[4] = 0x00
	msg[5] = 0x00
	msg[6] = 0x00
	msg[7] = 0x00 // 时间戳
	msg[8] = 0x00
	msg[9] = 0x00
	msg[10] = 0x00 // 消息流ID
	binary.BigEndian.PutUint32(msg[11:15], size)
	msg[15] = limitType
	return msg
}

// 创建chunk大小设置消息
func createSetChunkSizeMessage(size uint32) []byte {
	msg := make([]byte, 16)
	msg[0] = 0x02 // chunk stream ID
	msg[1] = 0x00
	msg[2] = 0x00
	msg[3] = 0x04 // 消息长度
	msg[4] = 0x00
	msg[5] = 0x00
	msg[6] = 0x00
	msg[7] = 0x00 // 时间戳
	msg[8] = 0x00
	msg[9] = 0x00
	msg[10] = 0x00 // 消息流ID
	binary.BigEndian.PutUint32(msg[11:], size)
	return msg
}

// 辅助函数：确保读取指定长度的数据
func readFull(conn net.Conn, buf []byte) (int, error) {
	n := 0
	for n < len(buf) {
		rn, err := conn.Read(buf[n:])
		if err != nil {
			return n + rn, err
		}
		n += rn
	}
	return n, nil
}

// 创建 FLV Tag 字节流（保持不变）
func createFlvTag(tagType uint8, data []byte, timestamp uint32) []byte {
	tagHeader := make([]byte, 11)
	tagHeader[0] = tagType

	dataLen := len(data)
	tagHeader[1] = byte(dataLen >> 16)
	tagHeader[2] = byte(dataLen >> 8)
	tagHeader[3] = byte(dataLen)

	tagHeader[4] = byte(timestamp >> 16)
	tagHeader[5] = byte(timestamp >> 8)
	tagHeader[6] = byte(timestamp)
	tagHeader[7] = byte(timestamp >> 24)

	tagHeader[8] = 0x00
	tagHeader[9] = 0x00
	tagHeader[10] = 0x00

	totalLen := 11 + dataLen
	tagFooter := make([]byte, 4)
	binary.BigEndian.PutUint32(tagFooter, uint32(totalLen))

	result := make([]byte, 0, 11+dataLen+4)
	result = append(result, tagHeader...)
	result = append(result, data...)
	result = append(result, tagFooter...)

	return result
}

// ------------------------------
// HTTP 服务：提供 HTTP-FLV 拉流接口（保持不变）
// ------------------------------
func startHTTPServer() {
	http.HandleFunc("/flv/", handleHTTPFLV)
	log.Println("HTTP 服务已启动，监听端口 8080（拉流地址：http://localhost:8080/flv/live/test）")
	if err := http.ListenAndServe("0.0.0.0:8080", nil); err != nil {
		log.Fatalf("HTTP 服务启动失败: %v", err)
	}
}

// 读取RTMP消息（简化版）
func readRTMPMessage(r *bufio.Reader) ([]byte, error) {
	// 读取消息头（简化实现）
	header := make([]byte, 12)
	n, err := io.ReadFull(r, header)
	if err != nil || n != 12 {
		return nil, err
	}

	// 解析消息长度
	messageLength := int(header[1])<<16 | int(header[2])<<8 | int(header[3])
	// 允许零长度消息（RTMP控制消息可以是零长度）
	if messageLength < 0 || messageLength > 16777215 { // RTMP最大消息长度
		return nil, fmt.Errorf("无效的消息长度: %d", messageLength)
	}

	// 读取消息数据（如果长度为0，则返回空切片）
	if messageLength == 0 {
		return []byte{}, nil
	}

	messageData := make([]byte, messageLength)
	n, err = io.ReadFull(r, messageData)
	if err != nil || n != messageLength {
		return nil, err
	}

	return messageData, nil
}

// 处理 HTTP-FLV 拉流请求（保持不变）
func handleHTTPFLV(w http.ResponseWriter, r *http.Request) {
	streamPath := r.URL.Path[len("/flv/"):]
	if streamPath == "" {
		http.Error(w, "流路径不能为空（示例：/flv/live/test）", http.StatusBadRequest)
		return
	}

	streamCache.RLock()
	_, exists := streamCache.data[streamPath]
	streamCache.RUnlock()
	if !exists {
		http.Error(w, fmt.Sprintf("流 %s 不存在（请先推流）", streamPath), http.StatusNotFound)
		return
	}

	clientAddr := r.RemoteAddr
	log.Printf("新的 HTTP-FLV 拉流请求，流路径: %s（客户端：%s）", streamPath, clientAddr)

	w.Header().Set("Content-Type", "video/x-flv")
	w.Header().Set("Transfer-Encoding", "chunked")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Cache-Control", "no-cache, no-store")

	writer := bufio.NewWriter(w)
	defer writer.Flush()

	streamCache.RLock()
	initialData := streamCache.data[streamPath].Bytes()
	streamCache.RUnlock()
	if _, err := writer.Write(initialData); err != nil {
		log.Printf("HTTP-FLV 发送初始数据失败: %v（客户端：%s）", err, clientAddr)
		return
	}
	writer.Flush()

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for range ticker.C {
		streamCache.RLock()
		buf, exists := streamCache.data[streamPath]
		streamCache.RUnlock()
		if !exists {
			log.Printf("流 %s 已断开，停止 HTTP-FLV 拉流（客户端：%s）", streamPath, clientAddr)
			return
		}

		streamCache.RLock()
		currentLen := buf.Len()
		lastSeq := streamCache.seq[streamPath]
		streamCache.RUnlock()

		if currentLen > int(lastSeq) {
			streamCache.RLock()
			newData := buf.Bytes()[lastSeq:currentLen]
			streamCache.RUnlock()

			if _, err := writer.Write(newData); err != nil {
				log.Printf("HTTP-FLV 发送实时数据失败: %v（客户端：%s）", err, clientAddr)
				return
			}
			writer.Flush()

			streamCache.Lock()
			streamCache.seq[streamPath] = uint32(currentLen)
			streamCache.Unlock()
		}

		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		} else {
			log.Printf("客户端 %s 不支持 Flush，停止拉流", clientAddr)
			return
		}
	}
}
