# This program was modified by Joseph Nahas / N01111405

import socket
import argparse
import struct

# Buffer size (must be >= 4 byte header + payload)
BUF_SIZE = 65535

def run_server(port, output_file):
    # 1. Create a UDP socket
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    # Increase socket buffers to avoid datagram truncation/WinError 10040
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4 * 1024 * 1024)
    except Exception:
        pass
    
    # 2. Bind the socket to the port (0.0.0.0 means all interfaces)
    server_address = ('', port)
    print(f"[*] Server listening on port {port}")
    print(f"[*] Using Stop-and-Wait ARQ to receive packets reliably.")
    print(f"[*] Server will save each received file as 'received_<ip>_<port>.jpg' based on sender.")
    sock.bind(server_address)

    # 3. Keep listening for new transfers
    try:
        while True:
            f = None
            sender_filename = None
            sender_addr = None
            expected_seq = 0  # Expected sequence number
            packets_received = 0
            buffer = {}  # Dictionary to store out-of-order packets: {seq_num: data}
            
            while True:
                data, addr = sock.recvfrom(BUF_SIZE)  # allow large datagrams
                
                if len(data) < 4:
                    print(f"[!] Received packet with insufficient data from {addr}")
                    continue
                
                # Parse sequence number (4 bytes, network order)
                seq_num = struct.unpack('!I', data[0:4])[0]
                packet_data = data[4:]
                
                # Handle FIN packet (seq=0xFFFFFFFF)
                if seq_num == 0xFFFFFFFF and packet_data == b'FIN':
                    print(f"[*] FIN packet received from {addr}.")
                    # Send FIN ACK
                    ack_packet = struct.pack('!I', 0xFFFFFFFF)
                    sock.sendto(ack_packet, addr)
                    if f:
                        f.close()
                    print("==== End of reception ====")
                    break
                
                # Initialize file on first packet (only if seq=0 to avoid restarting from stale packets)
                if f is None:
                    if seq_num != 0:
                        print(f"[!] Ignoring packet seq={seq_num} from {addr}: new transfers must start with seq=0")
                        continue
                    print("==== Start of reception ====")
                    ip, sender_port = addr
                    sender_filename = f"received_{ip.replace('.', '_')}_{sender_port}.jpg"
                    sender_addr = addr
                    f = open(sender_filename, 'wb')
                    print(f"[*] First packet (seq={seq_num}) from {addr}. File: '{sender_filename}'.")
                
                # Only accept packets from the same sender
                if addr != sender_addr:
                    print(f"[!] Ignoring packet from different sender {addr}")
                    continue
                
                # Reordering logic using buffer
                if seq_num == expected_seq:
                    # This is the packet we need! Write it.
                    f.write(packet_data)
                    packets_received += 1
                    print(f"[+] Received packet seq={seq_num}, size={len(packet_data)}, total packets={packets_received}")
                    
                    # Send ACK
                    ack_packet = struct.pack('!I', seq_num)
                    sock.sendto(ack_packet, sender_addr)
                    print(f"[+] Sent ACK for seq={seq_num}")
                    
                    expected_seq += 1
                    
                    # VITAL STEP: Check if the next packet is already waiting in buffer
                    while expected_seq in buffer:
                        buffered_data = buffer.pop(expected_seq)
                        f.write(buffered_data)
                        packets_received += 1
                        print(f"[+] Flushed buffered packet seq={expected_seq}, size={len(buffered_data)}")
                        expected_seq += 1
                
                elif seq_num > expected_seq:
                    # Packet arrived too early (out of order). Store it for later.
                    buffer[seq_num] = packet_data
                    print(f"[!] Out of order packet: seq={seq_num} (expected {expected_seq}), buffering. Buffer size: {len(buffer)}")
                    # Send ACK for last correctly received packet
                    # Send ACK for last correctly received packet (only if any)
                    if expected_seq > 0:
                        ack_packet = struct.pack('!I', expected_seq - 1)
                        sock.sendto(ack_packet, sender_addr)
                        print(f"[+] Sent duplicate ACK for seq={expected_seq - 1}")
                    else:
                        print(f"[!] No packets received yet; not sending duplicate ACK")
                
                else:
                    # Packet is old (duplicate). Ignore it.
                    print(f"[!] Duplicate packet: seq={seq_num} (expected {expected_seq})")
                    if expected_seq > 0:
                        ack_packet = struct.pack('!I', expected_seq - 1)
                        sock.sendto(ack_packet, sender_addr)
                        print(f"[+] Sent duplicate ACK for seq={expected_seq - 1}")
                    else:
                        print(f"[!] Duplicate packet ignored; no prior packets to ACK")
            
            print(f"[*] Total packets received from this transfer: {packets_received}")
    except KeyboardInterrupt:
        print("\n[!] Server stopped manually.")
    except Exception as e:
        print(f"[!] Error: {e}")
    finally:
        sock.close()
        print("[*] Server socket closed.")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Naive UDP File Receiver")
    parser.add_argument("--port", type=int, default=12001, help="Port to listen on")
    parser.add_argument("--output", type=str, default="received_file.jpg", help="File path to save data")
    args = parser.parse_args()

    try:
        run_server(args.port, args.output)
    except KeyboardInterrupt:
        print("\n[!] Server stopped manually.")
    except Exception as e:
        print(f"[!] Error: {e}")