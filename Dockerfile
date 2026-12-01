FROM python:3.12-slim-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends g++ && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY server.cpp channel.cpp channel.hpp worker_pool.cpp worker_pool.hpp ./
RUN g++ -std=c++17 -O2 -Wall -Wextra -Wpedantic -pthread -static-libstdc++ -static-libgcc server.cpp channel.cpp worker_pool.cpp -o server

FROM python:3.12-slim-bookworm
WORKDIR /app
COPY --from=build /src/server /app/server
COPY lan_server.py lan_protocol.py client.py /app/
RUN mkdir /channel && chown 10001:10001 /channel
USER 10001:10001
EXPOSE 8765/tcp
CMD ["python3", "/app/lan_server.py", "--server", "/app/server", "--file", "/channel/channel.txt"]
