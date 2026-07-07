import requests
import serial
import threading
import time
import uuid
import sys

TOKEN = " "

# 串口
PORT = "COM3"
BAUDRATE = 9600
TIMEOUT = 1

# api
CHAT_ID = "00000000-0000-0000-0000-000000000001"
URL = f"https://api.solian.app/messager/chat/{CHAT_ID}/messages"

HEADERS = {
    "Authorization": TOKEN,
    "Content-Type": "application/json",
    "Accept": "application/json",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    "Origin": "https://web.solian.app",
    "Referer": "https://web.solian.app/",
}

session = requests.Session()

# 全局
ser = None
shutdown_flag = threading.Event()

# 初始化串口 ========================================
def list_available_ports():
    from serial.tools import list_ports
    return [p.device for p in list_ports.comports()]

def init_serial():
    global ser
    try:
        ser = serial.Serial(
            port=PORT,
            baudrate=BAUDRATE,
            bytesize=serial.EIGHTBITS,
            parity=serial.PARITY_NONE,
            stopbits=serial.STOPBITS_ONE,
            timeout=TIMEOUT,
        )
        print(f"串口打开OK")
        return True
    except serial.SerialException as e:
        print(f"串口打开失败: {e}")
        return False
# 发送消息到串口 ========================================
def serial_send(message: str):
    if ser is None or not ser.is_open:
        print("[串口] 未连接")
        return
    try:
        data = (message + "\n").encode("utf-8")
        ser.write(data)
        ser.flush()
        print(f"[串口发送成功]")
    except serial.SerialException as L:
        print(f"[串口发送失败] {L}")

# API发送消息 ========================================
def api_send(content: str):
    payload = {
        "content": content,
        "attachments_id": [],
        "replied_message_id": None,
        "forwarded_message_id": None,
        "poll_id": None,
        "fund_id": None,
        "meta": {},
        "nonce": str(uuid.uuid4()),
    }
    try:
        resp = requests.post(URL, json=payload, headers=HEADERS, timeout=10)
        resp.raise_for_status()
        print(f"[API发送成功]")
    except requests.exceptions.HTTPError as err:
        print(f"[API发送失败] 网络连接失败: {err}")
    except requests.exceptions.Timeout:
        print("[API发送] 请求超时")
    except requests.exceptions.RequestException as err:
        print(f"[API发送] 异常: {err}")


# API接收消息部分 ========================================
# 认证
session = requests.Session()
session.headers.update({
    "Authorization": f"{TOKEN}",
})
okurl = "https://api.solian.app/messager/chat/00000000-0000-0000-0000-000000000001/messages?offset=0&take=60"
resp = session.get(okurl)# 发送认证请求
print(resp.status_code)

def fetch_messages():
    params = {"offset": 0, "take": 60}# 拉取一页
    try:
        resp = session.get(okurl, params=params, timeout=10)
        resp.raise_for_status()
        return resp.json()
    except Exception as e:
        print(f"[API接收] 请求失败: {e}")
        return []


#接收+发送
def serial_receive_loop():
    buf = b""
    last_recv_time = time.time()
    IDLE_FLUSH_TIMEOUT = 0.3  # 防止受干扰导致没有\n使缓冲区无法视为完整消息

    while not shutdown_flag.is_set():
        if ser is None or not ser.is_open:
            time.sleep(0.5)
            continue
        try:
            if ser.in_waiting > 0:
                data = ser.read(ser.in_waiting)
                buf += data
                last_recv_time = time.time()
                
                while True:
                    idx_rn = buf.find(b"\r\n")# 复用之前的拆分
                    idx_n = buf.find(b"\n")
                    idx_r = buf.find(b"\r")
                    idx = -1
                    delim_len = 0
                    if idx_rn != -1:
                        idx, delim_len = idx_rn, 2
                    elif idx_n != -1:
                        idx, delim_len = idx_n, 1
                    elif idx_r != -1:
                        idx, delim_len = idx_r, 1
                    else:
                        break
                    line = buf[:idx]
                    buf = buf[idx + delim_len:]
                    decoded = line.decode("utf-8", errors="replace").strip()
                    if decoded:
                        print(f"[串口接收] {decoded}")
                        api_send(decoded)
            else:
                # 检查缓冲区是否超时（上面防干扰配套）
                if buf and (time.time() - last_recv_time) > IDLE_FLUSH_TIMEOUT:
                    decoded = buf.decode("utf-8", errors="replace").strip()
                    if decoded:
                        print(f"[串口接收] {decoded}")
                        api_send(decoded)
                    buf = b""
                time.sleep(0.05)
        except serial.SerialException as e:
            print(f"[串口] 接收异常: {e}")
            break
        except Exception as e:
            print(f"[串口] 接收错误: {e}")
    print("[串口接收] 已退出")


#[API]轮询到串口发送 ========================================
def api_poll_loop():
    initial_msgs = fetch_messages()
    if not initial_msgs:
        print("[API轮询] 获取初始消息失败")
        return

    latest_seq = initial_msgs[0]["room_sequence"] if initial_msgs else 0
    print(f"[API轮询] 轮询开始")

    while not shutdown_flag.is_set():
        time.sleep(3)
        msgs = fetch_messages()
        if not msgs:
            continue

        new_msgs = [msg for msg in msgs if msg.get("room_sequence", 0) > latest_seq]# 消息过滤
        if new_msgs:
            latest_seq = max(msg["room_sequence"] for msg in new_msgs)
            for msg in reversed(new_msgs):# 按时间顺序转发
                sender = msg.get("sender") or {}
                account = sender.get("account") or {}
                username = account.get("name") or sender.get("username") or "unknown"
                content = msg.get("content", "")
                formatted = f"{username}: {content}"
                print(f"[API消息] {formatted}")
                serial_send(f"{username}: {content}")

# 主程序 ========================================
def main():
    if not init_serial():
        sys.exit(1)

    recv_thread = threading.Thread(target=serial_receive_loop, daemon=True)
    recv_thread.start()
  
    # API轮询到串口
    try:
        api_poll_loop()
        print("\n中断")
    finally:
        shutdown_flag.set()
        if ser and ser.is_open:
            ser.close()

if __name__ == "__main__":
    main()
