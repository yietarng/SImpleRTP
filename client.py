"""
UDP Client - Reliable Image Sender  (Stop-and-Wait)

Packet format (client -> server):
  [seq_num: 4B uint32] [checksum: 4B uint32 CRC32] [data_len: 4B uint32] [data: N bytes]

ACK format (server -> client):
  [seq_num: 4B uint32] [status: 1B  0=ACK, 1=NACK]

END sentinel: seq_num=0xFFFFFFFF, data_len=0, checksum=0

Error simulation:
  Set SIMULATE_ERROR_RATE to a value in [0, 1) to randomly corrupt
  a fraction of outgoing packets (for protocol testing only).
"""

import socket
import struct
import zlib
import os
import sys
import time
import random

HOST = '127.0.0.1'
PORT = 5005
CHUNK_SIZE  = 4096      # bytes per packet payload
TIMEOUT_SEC = 2.0       # seconds to wait for an ACK before retransmit
MAX_RETRIES = 15        # give up after this many failed attempts per packet

SIMULATE_ERROR_RATE = 0.0   # 0.0 = no simulation; e.g. 0.1 = corrupt ~10 % of packets

HEADER_FMT = '!III'    # seq_num, checksum, data_len
ACK_FMT    = '!IB'     # seq_num, status

STATUS_ACK  = 0
STATUS_NACK = 1

END_SEQ = 0xFFFFFFFF


def crc32(data: bytes) -> int:
    return zlib.crc32(data) & 0xFFFFFFFF


def build_packet(seq_num: int, data: bytes, corrupt: bool = False) -> bytes:
    checksum = crc32(data)
    if corrupt:
        checksum ^= 0xDEADBEEF          # intentionally break the checksum
    header = struct.pack(HEADER_FMT, seq_num, checksum, len(data))
    return header + data


def send_image(filepath: str) -> None:
    if not os.path.isfile(filepath):
        print(f"[Client] File not found: {filepath}")
        sys.exit(1)

    with open(filepath, 'rb') as f:
        image_data = f.read()

    total_bytes = len(image_data)
    chunks = [image_data[i:i + CHUNK_SIZE]
              for i in range(0, total_bytes, CHUNK_SIZE)]
    total_packets = len(chunks)

    print(f"[Client] Sending '{filepath}': {total_bytes} bytes, "
          f"{total_packets} packets (chunk size={CHUNK_SIZE} B)")
    print(f"[Client] Target: {HOST}:{PORT}  timeout={TIMEOUT_SEC}s  "
          f"max_retries={MAX_RETRIES}")
    if SIMULATE_ERROR_RATE > 0:
        print(f"[Client] *** Error simulation ON: "
              f"{SIMULATE_ERROR_RATE*100:.0f}% of packets will be corrupted ***")

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(TIMEOUT_SEC)

    start_time = time.time()

    for seq_num, chunk in enumerate(chunks):
        attempt = 0

        while attempt < MAX_RETRIES:
            attempt += 1

            # Optionally simulate a corrupted packet
            corrupt = (SIMULATE_ERROR_RATE > 0
                       and random.random() < SIMULATE_ERROR_RATE)
            packet = build_packet(seq_num, chunk, corrupt=corrupt)

            sock.sendto(packet, (HOST, PORT))

            if corrupt:
                print(f"[Client] Seq {seq_num}/{total_packets-1} "
                      f"[attempt {attempt}] — intentionally corrupted packet sent")
            else:
                print(f"[Client] Seq {seq_num}/{total_packets-1} "
                      f"[attempt {attempt}] — {len(chunk)} bytes sent")

            # Wait for ACK / NACK
            try:
                raw_ack, _ = sock.recvfrom(16)
                if len(raw_ack) < struct.calcsize(ACK_FMT):
                    print(f"[Client] Seq {seq_num}: malformed ACK, retransmitting.")
                    continue

                ack_seq, status = struct.unpack(ACK_FMT, raw_ack[:struct.calcsize(ACK_FMT)])

                if ack_seq != seq_num:
                    print(f"[Client] Seq {seq_num}: ACK seq mismatch "
                          f"(got {ack_seq}), retransmitting.")
                    continue

                if status == STATUS_ACK:
                    print(f"[Client] Seq {seq_num}: ACK received.")
                    break   # move on to the next packet

                if status == STATUS_NACK:
                    print(f"[Client] Seq {seq_num}: NACK received (checksum "
                          f"error on server), retransmitting.")
                    continue

            except socket.timeout:
                print(f"[Client] Seq {seq_num}: timeout waiting for ACK, "
                      f"retransmitting.")

        else:
            print(f"[Client] Seq {seq_num}: max retries ({MAX_RETRIES}) "
                  f"exceeded. Aborting.")
            sock.close()
            sys.exit(1)

    # ---- END sentinel ----------------------------------------------------
    end_packet = struct.pack(HEADER_FMT, END_SEQ, 0, 0)
    sock.sendto(end_packet, (HOST, PORT))
    print("[Client] END sentinel sent.")

    elapsed = time.time() - start_time
    throughput = total_bytes / elapsed / 1024
    print(f"[Client] Transfer complete in {elapsed:.2f}s  "
          f"({throughput:.1f} KB/s, {total_packets} packets).")

    sock.close()


if __name__ == '__main__':
    image_path = sys.argv[1] if len(sys.argv) > 1 else 'Lena.jpg'
    send_image(image_path)
