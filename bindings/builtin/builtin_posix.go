//go:build !windows
//go:generate sh -c "cd ../.. && mkdir -p build && cd build && cmake -DGO_BUILTIN_EXPORT_PKG_PATH=\"../bindings/builtin\" .. && make reindexer -j8"

package builtin

// #cgo CXXFLAGS: -std=c++20 -g -O2 -Wall -Wpedantic -Wextra -I../../cpp_src 
// #cgo CFLAGS: -std=c99 -g -O2 -Wall -Wpedantic -Wno-unused-variable -I../../cpp_src 
// #cgo LDFLAGS: -L${SRCDIR}/../../build/cpp_src/  -lreindexer -L/opt/homebrew/lib -lleveldb -lrocksdb -lsnappy -L/opt/local/lib/libomp -lomp -L/Library/Developer/CommandLineTools/SDKs/MacOSX.sdk/usr/lib -lbz2 -llz4 -lz -lzstd -lfriso_dict_resources -ldl -rdynamic -g
import "C"
