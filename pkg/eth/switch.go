package eth

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
)

// STUDENTS: edit this file

type macRequest struct {
	op       string // "learn, lookup, size"
	mac      MACAddress
	port     int
	respChan chan macResponse
}

type macResponse struct {
	port  int
	found bool
	size  int
}

// EthernetSwitch implements the ethernet switch functionality
type EthernetSwitch struct {
	ports         []Port
	sendQueueSize int
	macTable      chan macRequest
}

// NewEthernetSwitch create a new switch with sendQueueSize for the size of the sending buffers and the provided ports.
func NewEthernetSwitch(sendQueueSize int, ports ...Port) *EthernetSwitch {
	// STUDENTS: implement this

	return &EthernetSwitch{
		ports:         ports,         // each port has channels that hold frames
		sendQueueSize: sendQueueSize, // buffer size for send queue
		macTable:      make(chan macRequest),
	}

}

// Run the ethernet switch.
// Blocks until all the io.Readers of the ports are closed (return io.EOF).
// Returns any unrecoverable error from reading (other than io.EOF) or writing to the ports.
// Before returning, this closes the writer for each port.
func (sw *EthernetSwitch) Run() error {
	// STUDENTS: implement this

	numPorts := len(sw.ports)

	errChan := make(chan error, numPorts)

	// channels to signal when the reader, writer, and processor are done, replace sync.WaitGroup
	readerDone := make(chan int, numPorts)
	writerDone := make(chan int, numPorts)
	processorDone := make(chan int, numPorts)

	recvQueues := make([]chan *Frame, numPorts)
	sendQueues := make([]chan *Frame, numPorts)

	for i := range recvQueues {
		recvQueues[i] = make(chan *Frame)
		sendQueues[i] = make(chan *Frame, sw.sendQueueSize)
	}

	go func() {
		table := make(map[MACAddress]int)
		for macReq := range sw.macTable {
			// STUDENTS: use the req.op to determine what to do
			switch macReq.op {
			case "learn":
				fmt.Println("I'm learning a mac address", macReq.mac)
				table[macReq.mac] = macReq.port
				fmt.Println("learned, the table is", table)
				fmt.Println("---")
			case "lookup":
				fmt.Println("I'm looking up a mac address", macReq.mac)
				port, found := table[macReq.mac]
				fmt.Println("port is", port)
				fmt.Println("found is", found)
				macReq.respChan <- macResponse{port: port, found: found}
				fmt.Println("added to the response channel", macReq.respChan)
				fmt.Println("---")

			case "size":
				fmt.Println("I'm getting the size of the mac table")
				macReq.respChan <- macResponse{size: len(table)}
				fmt.Println("size is", macReq.respChan)
				fmt.Println("---")

			default:
				panic("unknown op")
			}
		}
		fmt.Println("------")
	}()

	for i, port := range sw.ports {
		go func(id int, p Port) {
			sw.readPort(p, recvQueues[id], errChan)
			readerDone <- id
		}(i, port)

		go func(id int) {
			sw.processPort(id, recvQueues[id], sendQueues, sw.macTable)
			processorDone <- id
		}(i)

		go func(id int, p Port) {
			sw.writePort(p, sendQueues[id], errChan)
			writerDone <- id
		}(i, port)
	}

	for i := 0; i < numPorts; i++ {
		<-readerDone
	}

	// 2. Wait for all processors
	for i := 0; i < numPorts; i++ {
		<-processorDone
	}

	// 3. Close sendQueues → writers will exit
	for _, sq := range sendQueues {
		close(sq)
	}

	// 4. Wait for all writers
	for i := 0; i < numPorts; i++ {
		<-writerDone
	}

	// 5. Close MAC table
	close(sw.macTable)

	// 6. Close all ports
	for _, port := range sw.ports {
		port.Close()
	}

	// err handle with errChan
	// 6. Close all ports, capture close errors
	var closeErr error
	for _, port := range sw.ports {
		if err := port.Close(); err != nil {
			if closeErr == nil { // Keep first error
				closeErr = err
			}
		}
	}

	// 7. Drain errChan (non-blocking)
	var readWriteErr error
	for {
		select {
		case err := <-errChan:
			if readWriteErr == nil { // Keep first error
				readWriteErr = err
			}
		default:
			// Channel empty, done draining
			goto done
		}
	}
done:

	// 8. Return first error found (read/write errors take priority)
	if readWriteErr != nil {
		return readWriteErr
	}
	if closeErr != nil {
		return closeErr
	}

	return nil

}

// RunSize returns the number of elements of the MAC table
// This may only be called while Run() is called.
func (sw *EthernetSwitch) RunSize() int {
	// STUDENTS: implement this

	respChan := make(chan macResponse, 1)
	sw.macTable <- macRequest{
		op:       "size",
		respChan: respChan,
	}
	resp := <-respChan
	return resp.size
}

// ReadFrame reads a single frame from r.
// If the frame is not valid, return a nil Frame and a nil error.
func ReadFrame(r io.Reader) (*Frame, error) {
	// STUDENTS: implement this
	header := make([]byte, 14)
	_, err := io.ReadFull(r, header)
	if err != nil {
		return nil, fmt.Errorf("error reading frame header: %w", err)
	}

	length := binary.BigEndian.Uint16(header[12:14])

	if length > 1500 {
		return nil, errors.New("frame too large")
	}

	data := make([]byte, length)
	_, err = io.ReadFull(r, data)
	if err != nil {
		return nil, fmt.Errorf("error reading frame data: %w", err)
	}

	fullFrame := make([]byte, 14+int(length))
	copy(fullFrame[:14], header)
	copy(fullFrame[14:], data)
	expectedCRC := crc32.ChecksumIEEE(fullFrame)
	crc := make([]byte, 4)
	_, err = io.ReadFull(r, crc)
	if err != nil {
		return nil, fmt.Errorf("error reading frame crc: %w", err)
	}
	receivedCRC := binary.BigEndian.Uint32(crc)

	if expectedCRC != receivedCRC {
		return nil, nil // NOT an error - allows continued reading
	}

	var dst, src MACAddress
	copy(dst[:], header[0:6])
	copy(src[:], header[6:12])

	frame := Frame{
		Destination: dst,
		Source:      src,
		Data:        data,
	}

	return &frame, nil
}

// WriteFrame write the ethernet frame to w.
func WriteFrame(w io.Writer, frame Frame) (int, error) {
	// STUDENTS: implement this

	buf := make([]byte, 14+len(frame.Data)+4)                       // build the frame
	copy(buf[0:6], frame.Destination[:])                            // destination
	copy(buf[6:12], frame.Source[:])                                // source
	binary.BigEndian.PutUint16(buf[12:14], uint16(len(frame.Data))) // ethertype
	copy(buf[14:14+len(frame.Data)], frame.Data)                    // payload
	crc := crc32.ChecksumIEEE(buf[:14+len(frame.Data)])             // frame check sequence 32 bit crc
	binary.BigEndian.PutUint32(buf[14+len(frame.Data):], crc)       // this is where the crc is written
	n, err := w.Write(buf)                                          // ensure frame is written
	if err != nil {
		return n, fmt.Errorf("error writing frame: %w", err)
	}
	return n, nil
}

func (sw *EthernetSwitch) writePort(port io.Writer, sendQueue <-chan *Frame, errChan chan error) {
	for frame := range sendQueue {
		fmt.Println("writing frame", *frame, "to port", port)
		_, err := WriteFrame(port, *frame)
		if err != nil {
			fmt.Println("error writing frame", err)
			errChan <- err
			return
		}
	}
	fmt.Println("---writeport---", port)
}

func (sw *EthernetSwitch) readPort(port io.Reader, recvQueue chan<- *Frame, errChan chan error) {
	defer close(recvQueue)
	for {
		frame, err := ReadFrame(port)
		if err != nil {
			if errors.Is(err, io.EOF) {
				fmt.Println("normal closing io.EOF")
				return
			}
			fmt.Println("error reading frame", err)
			errChan <- err
			return
		}
		if frame == nil {
			continue
		}
		fmt.Println("successfully received frame", frame)
		recvQueue <- frame
	}
}

func (sw *EthernetSwitch) processPort( //nolint:gocognit
	portID int,
	frames <-chan *Frame,
	sendQueues []chan *Frame,
	macTable chan<- macRequest,
) {
	for frame := range frames { // Exit when reader closes channel

		// 1. LEARN: Record source MAC (skip broadcast)
		if frame.Source != BroadcastAddress {
			macTable <- macRequest{
				op:   "learn",
				mac:  frame.Source,
				port: portID,
			}
		}
		// 2. FORWARD: Determine destination
		if frame.Destination == BroadcastAddress {
			// Broadcast: send to all ports except source
			for i, sq := range sendQueues {
				if i == portID {
					continue // Don't send back to source port
				}
				select {
				case sq <- frame:
				default: // Queue full, drop
				}
			}
		} else {
			// Unicast: lookup destination
			respChan := make(chan macResponse, 1)
			macTable <- macRequest{
				op:       "lookup",
				mac:      frame.Destination,
				respChan: respChan,
			}
			resp := <-respChan

			if resp.found {
				// Known destination: send to specific port
				fmt.Println("known destination, sending to port", resp.port)
				select {
				case sendQueues[resp.port] <- frame:
				default: // Drop if full
				}
			} else {
				// Unknown destination: flood all except source
				fmt.Println("unknown destination, flooding all except source")
				for i, sq := range sendQueues {
					if i == portID {
						continue
					}
					select {
					case sq <- frame:
					default:
					}
				}
			}
		}
	}
	fmt.Println("---processport---")

}
