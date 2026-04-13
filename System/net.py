import socket, ssl, time

t = time.time()
print("DNS…")
socket.getaddrinfo("api.openai.com", 443)
print("DNS OK", time.time()-t)

t = time.time()
print("TCP connect…")
s = socket.create_connection(("api.openai.com", 443), timeout=10)
print("TCP OK", time.time()-t)

t = time.time()
print("TLS handshake…")
ctx = ssl.create_default_context()
ss = ctx.wrap_socket(s, server_hostname="api.openai.com")
print("TLS OK", time.time()-t)
ss.close()
