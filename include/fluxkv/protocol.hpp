#pragma once

#include "fluxkv/store.hpp"

namespace fluxkv {

std::string execute(Store& store, std::string_view line, const std::filesystem::path& snapshot_path);

} // namespace fluxkv
