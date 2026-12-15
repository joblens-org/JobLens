/* Copyright 2026 - 2026 wzycc
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License. */
#include "writer/stream_frame.hpp"

#include <ostream>
#include <streambuf>
#include <sys/uio.h>

namespace joblens::profile {
namespace {

// dump() can build an unbounded intermediate string (escaping expands JSON).
// Keep the serializer inside the budget even for a record that won't fit.
class BoundedJson : public std::streambuf {
public:
    explicit BoundedJson(size_t max) : max_(max) { text.reserve(max); }
    std::string text;

protected:
    std::streamsize xsputn(const char* data, std::streamsize size) override {
        if (size_t(size) > max_ - text.size()) throw FrameTooLarge{};
        text.append(data, static_cast<size_t>(size));
        return size;
    }
    int_type overflow(int_type ch) override {
        if (traits_type::eq_int_type(ch, traits_type::eof())) return traits_type::not_eof(ch);
        const auto c = traits_type::to_char_type(ch);
        xsputn(&c, 1);
        return ch;
    }

private:
    size_t max_;
};

void append_u32(std::string& bytes, uint32_t value) {
    for (int i = 24; i >= 0; i -= 8) bytes.push_back(static_cast<char>(value >> i));
}

} // namespace

StreamFrame make_stream_frame(const nlohmann::json& metadata, const OutputPayload* payload) {
    StreamFrame frame;
    if (payload) {
        if (auto doc = std::get_if<Document>(payload)) {
            BoundedJson buffer(kMaxDocument);
            std::ostream out(&buffer);
            out.exceptions(std::ios::badbit | std::ios::failbit);
            out << doc->value;
            frame.json_body = std::move(buffer.text);
        } else {
            frame.binary = &std::get<Binary>(*payload);
            if (frame.binary->bytes.size() > kMaxBinary) throw FrameTooLarge{};
        }
    }
    const auto text = metadata.dump();
    if (text.size() > kMaxMetadata) throw FrameTooLarge{};
    frame.prefix.reserve(8 + text.size());
    append_u32(frame.prefix, static_cast<uint32_t>(text.size()));
    append_u32(frame.prefix, static_cast<uint32_t>(frame.binary ? frame.binary->bytes.size() : frame.json_body.size()));
    frame.prefix += text;
    return frame;
}

size_t StreamFrame::size() const {
    return prefix.size() + (binary ? binary->bytes.size() : json_body.size());
}

ssize_t StreamFrame::write_some(int fd, size_t offset, size_t max_bytes) const {
    iovec parts[2];
    int count = 0;
    auto append = [&](const void* data, size_t length) {
        if (offset >= length) {
            offset -= length;
            return;
        }
        const auto n = std::min(length - offset, max_bytes);
        if (n) parts[count++] = {const_cast<char*>(static_cast<const char*>(data) + offset), n};
        max_bytes -= n;
        offset = 0;
    };
    append(prefix.data(), prefix.size());
    if (binary) append(binary->bytes.data(), binary->bytes.size());
    else append(json_body.data(), json_body.size());
    return ::writev(fd, parts, count);
}

} // namespace joblens::profile
