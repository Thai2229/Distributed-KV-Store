#include "kvstore/slot_table.h"

#include <stdexcept>

namespace kvstore {

std::string Encode(const SlotCommand&) { throw std::logic_error("not implemented"); }
std::optional<SlotCommand> DecodeSlotCommand(std::string_view) {
  throw std::logic_error("not implemented");
}
SlotTable::SlotTable(uint32_t self_shard) : self_(self_shard), slots_{} {
  throw std::logic_error("not implemented");
}
bool SlotTable::Initialized() const { throw std::logic_error("not implemented"); }
SlotInfo SlotTable::Info(uint32_t) const { throw std::logic_error("not implemented"); }
ServeResult SlotTable::Serves(uint32_t, bool) const { throw std::logic_error("not implemented"); }
ApplyResult SlotTable::Apply(const SlotCommand&) { throw std::logic_error("not implemented"); }
std::array<uint32_t, 256> SlotTable::OwnerMap() const { throw std::logic_error("not implemented"); }
std::string SlotTable::Serialize() const { throw std::logic_error("not implemented"); }
bool SlotTable::Restore(std::string_view, SlotTable&) { throw std::logic_error("not implemented"); }

}  // namespace kvstore
