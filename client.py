# This program was modified by Joseph Nahas / N01111405

import socket
import argparse
import time
import os
import struct

DEFAULT_TIMEOUT = 2.0  # base timeout for ACK (seconds)
MAX_RETRIES = 100      # allow many retransmits under high loss
PACKET_SIZE = 4096

def run_client(target_ip, target_port, input_file):
    # 1. Create a UDP socket
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(DEFAULT_TIMEOUT)  # Set timeout for recvfrom
    server_address = (target_ip, target_port)

    print(f"[*] Sending file '{input_file}' to {target_ip}:{target_port}")
    print(f"[*] Using Stop-and-Wait ARQ with timeout={DEFAULT_TIMEOUT}s, max_retries={MAX_RETRIES}")

    if not os.path.exists(input_file):
        print(f"[!] Error: File '{input_file}' not found.")
        return

    try:
        # Read entire file into chunks so sender can window over them
        chunks = []
        with open(input_file, 'rb') as f:
            while True:
                c = f.read(PACKET_SIZE)
                if not c:
                    break
                chunks.append(c)

        total_chunks = len(chunks)
        print(f"[*] File split into {total_chunks} chunks of up to {PACKET_SIZE} bytes")

        # Go-Back-N parameters
        WINDOW_SIZE = 32  # larger window for faster throughput
        base = 0
        nextseq = 0
        packets_sent = 0
        packets_acked = 0

        # Timer
        timer_start = None
        TIMER_INTERVAL = 1.5  # shorter timeout to retransmit faster on loss

        # Use short recv timeout to allow loop to send/receive frequently
        sock.settimeout(0.1)

        while base < total_chunks:
            # Send packets in window
            while nextseq < total_chunks and nextseq < base + WINDOW_SIZE:
                pkt = struct.pack('!I', nextseq) + chunks[nextseq]
                sock.sendto(pkt, server_address)
                packets_sent += 1
                print(f"[*] Sent packet seq={nextseq}, size={len(chunks[nextseq])}, window=[{base},{base+WINDOW_SIZE-1}]")
                if timer_start is None:
                    timer_start = time.monotonic()
                nextseq += 1

            # Wait for ACK or check timer
            try:
                ack_data, _ = sock.recvfrom(4)
                ack_seq = struct.unpack('!I', ack_data[0:4])[0]
                # FIN ack handling (shouldn't happen here)
                if ack_seq == 0xFFFFFFFF:
                    continue

                if ack_seq >= base:
                    advanced = ack_seq - base + 1
                    packets_acked += advanced
                    base = ack_seq + 1
                    print(f"[+] Cumulative ACK received for seq={ack_seq}, base now {base}")
                    if base == nextseq:
                        timer_start = None
                    else:
                        timer_start = time.monotonic()
                else:
                    print(f"[!] Old ACK received: {ack_seq} (base {base})")
            except socket.timeout:
                # Check for timeout of oldest unacked packet
                if timer_start and (time.monotonic() - timer_start) >= TIMER_INTERVAL:
                    print(f"[!] Timeout, retransmitting window starting at base={base}")
                    # Retransmit all packets in window
                    for seq in range(base, nextseq):
                        pkt = struct.pack('!I', seq) + chunks[seq]
                        sock.sendto(pkt, server_address)
                        packets_sent += 1
                        print(f"[*] Retransmitted packet seq={seq}")
                    timer_start = time.monotonic()

        # All data acked; send FIN and wait for FIN ACK
        fin_seq = 0xFFFFFFFF
        fin_packet = struct.pack('!I', fin_seq) + b'FIN'
        retries = 0
        while retries < MAX_RETRIES:
            try:
                sock.sendto(fin_packet, server_address)
                sock.settimeout(DEFAULT_TIMEOUT * (1 + retries * 0.2))
                ack = sock.recvfrom(4)
                ack_seq = struct.unpack('!I', ack[0][0:4])[0]
                if ack_seq == fin_seq:
                    print(f"[+] FIN packet ACKed by server.")
                    packets_acked += 1
                    break
            except socket.timeout:
                retries += 1
                print(f"[!] FIN timeout, retry {retries}/{MAX_RETRIES}")

        print(f"\n[*] File transmission complete.")
        print(f"[*] Packets sent: {packets_sent}, Packets ACKed: {packets_acked}")

    except Exception as e:
        print(f"[!] Error: {e}")
    finally:
        sock.close()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Naive UDP File Sender")
    parser.add_argument("--target_ip", type=str, default="127.0.0.1", help="Destination IP (Relay or Server)")
    parser.add_argument("--target_port", type=int, default=12000, help="Destination Port")
    parser.add_argument("--file", type=str, required=True, help="Path to file to send")
    args = parser.parse_args()

    run_client(args.target_ip, args.target_port, args.file)