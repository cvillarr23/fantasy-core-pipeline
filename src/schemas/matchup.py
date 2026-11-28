"""Shapes shared by the matchup and roster lines."""
from typing import List, Optional

from pydantic import BaseModel, Field


SLOT_NAMES = (
    "Trigger slot name (RB, WR, TE, FLEX, ... via lineup_solver.worker_slot), the names "
    "/v1/trigger/lineup takes. Not the roster line's slot name, where the flex slot is RB/WR/TE."
)


class SuggestedSwapMove(BaseModel):
    """A starter who must change slots so the swap's add fits. `player_id` is ESPN's id."""
    player_id: str
    name: str
    from_slot: str = Field(description=SLOT_NAMES)
    to_slot: str = Field(description=SLOT_NAMES)


class SuggestedSwap(BaseModel):
    """The solver's lineup hint on the line of the starter it would bench.

    `bench_for` is the added player's name, `add_player_id` his ESPN id, `slot` the trigger slot
    he ends in, and `moves` the displaced starters (empty for a plain swap). A chain swap is
    applied by benching this line's player, starting the add in `slot`, and re-slotting each
    move. `slot`, `from_slot` and `to_slot` are trigger slot names (RB, WR, TE, FLEX via
    `worker_slot`), not the roster line's names (the flex slot is `RB/WR/TE` there). `slot` is
    null only for a hint built before the field existed."""
    bench_for: str
    add_player_id: Optional[str] = None
    slot: Optional[str] = Field(default=None, description=SLOT_NAMES)
    moves: List[SuggestedSwapMove] = []
