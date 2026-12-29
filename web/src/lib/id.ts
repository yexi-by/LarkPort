// 内网 HTTP 也支持 getRandomValues，发送幂等键和界面通知共用 128 位随机标识。
export function newId(): string {
  return Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) =>
    b.toString(16).padStart(2, "0"),
  ).join("");
}
