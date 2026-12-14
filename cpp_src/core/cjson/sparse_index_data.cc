#include "sparse_index_data.h"
#include "core/payload/fieldsset.h"

namespace reindexer {

SparseIndexData::SparseIndexData(std::string n, IndexType idxType, KeyValueType t, IsArray a, const FieldsSet& fs)
	: name{std::move(n)}, dataType{t}, indexType{idxType}, isArray{a} {
	assertrx(fs.Size() > 0);
	assertrx(fs.Paths().size() == fs.Size());
	paths.reserve(fs.Size());
	for (const auto& path : fs.Paths()) {
		paths.push_back(path);
	}
}

}  // namespace reindexer
