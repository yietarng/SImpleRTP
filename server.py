"""
UDP Server - Reliable Image Receiver

Packet format (client -> server):
  [seq_num: 4B uint32] [checksum: 4B uint32 CRC32] [data_len: 4B uint32] [data: N bytes]

ACK format (server -> client):
  [seq_num: 4B uint32] [status: 1B  0=ACK, 1=NACK]

END sentinel: seq_num=0xFFFFFFFF, data_len=0
"""

import socket
import struct
import zlib
import os
import sys

HOST = '127.0.0.1'
PORT = 5005
BUFFER_SIZE = 65535   # max UDP datagram
OUTPUT_FILE = 'received_Lena.jpg'

HEADER_FMT = '!III'   # seq_num, checksum, data_len
HEADER_SIZE = struct.calcsize(HEADER_FMT)   # 12 bytes

ACK_FMT = '!IB'       # seq_num, status
ACK_SIZE = struct.calcsize(ACK_FMT)         # 5 bytes

STATUS_ACK  = 0
STATUS_NACK = 1

END_SEQ = 0xFFFFFFFF


def crc32(data: bytes) -> int:
    return zlib.crc32(data) & 0xFFFFFFFF


def send_ack(sock, addr, seq_num: int, status: int) -> None:
    ack = struct.pack(ACK_FMT, seq_num, status)
    sock.sendto(ack, addr)


def run_server():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((HOST, PORT))
    print(f"[Server] Listening on {HOST}:{PORT}")

    # seq_num -> bytes, keeps only first valid copy of each packet
    received: dict[int, bytes] = {}

    while True:
        try:
            raw, addr = sock.recvfrom(BUFFER_SIZE)
        except KeyboardInterrupt:
            print("\n[Server] Interrupted.")
            break

        if len(raw) < HEADER_SIZE:
            print("[Server] Packet too short, discarding.")
            continue

        seq_num, checksum, data_len = struct.unpack(HEADER_FMT, raw[:HEADER_SIZE])
        data = raw[HEADER_SIZE:]

        # ---- END sentinel ------------------------------------------------
        if seq_num == END_SEQ and data_len == 0:
            print("[Server] END signal received. Transfer complete.")
            break

        # ---- Length sanity -----------------------------------------------
        if len(data) != data_len:
            print(f"[Server] Seq {seq_num}: length mismatch "
                  f"(header={data_len}, actual={len(data)}), sending NACK.")
            send_ack(sock, addr, seq_num, STATUS_NACK)
            continue

        # ---- Checksum verification ----------------------------------------
        actual_crc = crc32(data)
        if actual_crc != checksum:
            print(f"[Server] Seq {seq_num}: checksum error "
                  f"(expected={checksum:#010x}, got={actual_crc:#010x}), sending NACK.")
            send_ack(sock, addr, seq_num, STATUS_NACK)
            continue

        # ---- Valid packet -------------------------------------------------
        if seq_num not in received:
            received[seq_num] = data
            print(f"[Server] Seq {seq_num}: OK ({data_len} bytes) — stored. "
                  f"Total packets so far: {len(received)}")
        else:
            print(f"[Server] Seq {seq_num}: duplicate, discarding payload.")

        send_ack(sock, addr, seq_num, STATUS_ACK)

    sock.close()

    # ---- Reconstruct image -----------------------------------------------
    if not received:
        print("[Server] No data received.")
        return

    with open(OUTPUT_FILE, 'wb') as f:
        for seq in sorted(received):
            f.write(received[seq])

    size = os.path.getsize(OUTPUT_FILE)
    print(f"[Server] Image saved to '{OUTPUT_FILE}' ({size} bytes, "
          f"{len(received)} packets).")


if __name__ == '__main__':
    run_server()
