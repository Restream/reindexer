//go:build !windows
//go:generate sh -c "cd ../.. && mkdir -p build && cd build && cmake -DGO_BUILTIN_SERVER_EXPORT_PKG_PATH=\"../../bindings/builtinserver\" .. && make reindexer_server_library reindexer -j8"

package builtinserver

// #cgo CXXFLAGS: -std=c++20 -g -O2 -Wall -Wpedantic -Wextra -I../../cpp_src 
// #cgo CFLAGS: -std=c99 -g -O2 -Wall -Wpedantic -Wno-unused-variable -I../../cpp_src 
// #cgo LDFLAGS: -L${SRCDIR}/../../build/cpp_src/ -L${SRCDIR}/../../build/cpp_src/server/ -lreindexer_server_library  -lreindexer -L/opt/homebrew/lib -lleveldb -lrocksdb -lsnappy -L/opt/local/lib/libomp -lomp -L/Library/Developer/CommandLineTools/SDKs/MacOSX.sdk/usr/lib -lbz2 -llz4 -lz -lzstd -lfriso_dict_resources -ldl -lreindexer_server_resources -lm -rdynamic -g
import "C"
