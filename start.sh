#!/bin/sh
set -eu

papka=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
cd "$papka"

rezhim=${1:-server}
if [ "$#" -gt 0 ]; then
    shift
fi

case "$rezhim" in
    server)
        mkdir -p .build
        "${CXX:-c++}" -std=c++17 -O2 -Wall -Wextra -Wpedantic -pthread \
            server.cpp channel.cpp worker_pool.cpp -o .build/server
        exec "${PYTHON:-python3}" lan_server.py --server ./.build/server "$@"
        ;;
    client)
        exec "${PYTHON:-python3}" client.py "$@"
        ;;
    gui)
        exec "${PYTHON:-python3}" client_gui.py "$@"
        ;;
    -h|--help)
        printf '%s\n' \
            './start.sh server [--port 8765] [--file ./channel.txt]' \
            './start.sh client --host IP_СЕРВЕРА [--count 10]' \
            './start.sh gui --host IP_СЕРВЕРА [--port 8765]'
        ;;
    *)
        printf '%s\n' 'Режимы запуска: server, client, gui. Подсказка: ./start.sh --help' >&2
        exit 2
        ;;
esac
