#pragma once

#include <iterator>
#include <string_view>
#include <tuple>

#include "estl/defines.h"
#include "estl/h_vector.h"
#include "estl/tokenizer_range.h"
#include "tools/assertrx.h"

namespace reindexer {

class CompositeAllowed;
class FieldAllowed;
class NullAllowed;
class Variant;
class WrSerializer;

enum [[nodiscard]] TokenType { TokenEnd, TokenName, TokenNumber, TokenString, TokenOp, TokenSymbol, TokenSign };

class [[nodiscard]] Token {
public:
	using StorageT = h_vector<char, 20>;

	explicit Token(TokenType type = TokenSymbol, size_t pos = 0) noexcept : type_(type), pos_(pos) {}
	template <std::input_iterator It>
	Token(TokenType type, It textBeg, It textEnd) : type_(type), text_(textBeg, textEnd) {}
	Token(const Token&) = delete;
	Token& operator=(const Token&) = delete;
	Token(Token&&) noexcept = default;
	Token& operator=(Token&&) noexcept = default;

	RX_ALWAYS_INLINE std::string_view Text() const noexcept { return std::string_view(text_.data(), text_.size()); }
	TokenType Type() const noexcept { return type_; }
	/// Query offset just after this token, before trailing space and `--` comments.
	size_t SourceEnd() const noexcept { return sourceEnd_; }
	/// Double-quoted identifier (`"name"`). Single quotes produce TokenString, not a quoted name.
	bool Quoted() const noexcept { return quoted_; }
	/// Unquoted TokenName equal to `kw` (case-insensitive). Quoted names and strings are never keywords.
	bool IsKeyword(std::string_view kw) const noexcept;

private:
	friend class Tokenizer;

	TokenType type_ = TokenSymbol;
	StorageT text_;
	size_t pos_;
	size_t sourceEnd_ = 0;
	bool quoted_ = false;
};

class [[nodiscard]] Tokenizer {
public:
	class [[nodiscard]] Flags {
	public:
		enum [[nodiscard]] Values : int {
			NoFlags = 0,
			ToLower = 1,
			TreatSignAsToken = 1 << 1,
			InOrderBy = 1 << 2,
			NoLineComments = 1 << 3,
			Last = NoLineComments
		};

		explicit Flags(int f) noexcept : f_(f) {
			assertrx(f <= (Values::NoFlags | Values::ToLower | Values::TreatSignAsToken | Values::InOrderBy | Values::NoLineComments |
						   Values::Last));
		}
		Flags(Values f) noexcept : f_(f) {}

		RX_ALWAYS_INLINE bool HasToLower() const noexcept { return f_ & Values::ToLower; }
		RX_ALWAYS_INLINE bool HasTreatSignAsToken() const noexcept { return f_ & Values::TreatSignAsToken; }
		RX_ALWAYS_INLINE bool HasInOrderBy() const noexcept { return f_ & Values::InOrderBy; }
		RX_ALWAYS_INLINE bool HasNoLineComments() const noexcept { return f_ & Values::NoLineComments; }

	private:
		int f_ = Values::NoFlags;
	};

	explicit Tokenizer(std::string_view query) noexcept : q_(query), cur_(query.begin()) {}
	Token NextToken(Flags f = Flags(Flags::ToLower));
	void SkipToken(Flags f = Flags(Flags::ToLower)) { std::ignore = NextToken(f); }
	Token PeekToken(Flags f = Flags(Flags::ToLower)) {
		auto saveCur = cur_;
		auto savePos = pos_;
		auto res = NextToken(f);
		cur_ = saveCur;
		pos_ = savePos;
		return res;
	}
	Token PeekSecondToken(Flags f = Flags(Flags::ToLower)) {
		auto saveCur = cur_;
		auto savePos = pos_;
		auto res = NextToken(f);
		if (res.Type() != TokenEnd) {
			res = NextToken(f);
		}
		cur_ = saveCur;
		pos_ = savePos;
		return res;
	}
	void SkipSpace(Flags f = Flags(Flags::NoFlags)) noexcept;
	bool End() const noexcept { return cur_ == q_.end(); }
	size_t GetPos() const noexcept { return pos_; }
	size_t GetPrevPos() const;
	void SetPos(size_t pos) noexcept {
		int delta = pos - pos_;
		pos_ += delta;
		cur_ += delta;
	}
	TokenizerRange Where();
	TokenizerRange Where(const Token& token) const noexcept;
	TokenizerRange Where(size_t startPos, size_t endPos) const noexcept { return where(startPos, endPos); }
	size_t Length() const noexcept { return q_.length(); }
	const char* Begin() const noexcept { return q_.data(); }

private:
	TokenizerRange where(size_t start_pos, size_t last_pos) const noexcept;

	std::string_view q_;
	std::string_view::const_iterator cur_;
	size_t pos_ = 0;
};

inline bool isSymbol(const Token& tok, std::string_view symbol) noexcept { return tok.Type() == TokenSymbol && tok.Text() == symbol; }

Variant Token2kv(const Token&, Tokenizer&, CompositeAllowed, FieldAllowed, NullAllowed);
Variant GetVariantFromToken(const Token& tok);

bool FieldNameNeedsQuotes(std::string_view name) noexcept;
void PrintQuotedFieldName(WrSerializer& ser, std::string_view name);
void PrintQuotedString(WrSerializer& ser, std::string_view str);
void PrintFieldName(WrSerializer& ser, std::string_view name);
void PrintFieldName(WrSerializer& ser, std::string_view ns, std::string_view field);

}  // namespace reindexer
