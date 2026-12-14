"""Request payloads for the /v1/trigger/* routes (src/api/routes.py).

Each payload's dump is the body queued for the browser worker, so field order, defaults and
`exclude=True` fields are part of the queue contract in docs/asyncapi.yaml.
"""
import re
from typing import Annotated, List, Literal, Optional, Union

from pydantic import BaseModel, Discriminator, Field, Tag, model_validator


class SwapInstruction(BaseModel):
    # Excluded from the dump so a swap's published body stays exactly what it was before
    # entries had kinds; the worker reads a missing kind as a swap.
    kind: Literal["swap"] = Field(
        "swap",
        exclude=True,
        description="Optional. Omitted or 'swap' means bench drop_player_id and promote add_player_id into slot.",
    )
    drop_player_id: str = Field(
        ...,
        description="ESPN player id of the starter to bench. Must be ESPN's, not the internal Sleeper players.player_id - the two id spaces overlap numerically, so the wrong namespace can silently swap a different player",
    )
    add_player_id: str = Field(
        ...,
        description="ESPN player id of the player to elevate to the active lineup. Must be ESPN's, not the internal Sleeper players.player_id - same id-namespace trap as drop_player_id",
    )
    slot: str = Field(
        ..., description="Target lineup position frame (e.g., RB1, WR2, FLEX)"
    )
    drop_player_name: Optional[str] = Field(
        None,
        description=(
            "Display name of the drop player. Optional, but lets the gateway's id-namespace "
            "guard reject an id that is both some player's espn_id and this player's internal "
            "player_id - without it only a purely internal id can be caught."
        ),
    )
    add_player_name: Optional[str] = Field(
        None,
        description="Display name of the add player, for the same id-namespace cross-check as drop_player_name.",
    )
    matchup_multiplier: Optional[float] = Field(
        None,
        description=(
            "Opponent-defense-strength multiplier applied to the added player's VORP for "
            "this week, in [0.9, 1.1]. 1.0 (neutral) when MATCHUP_WEIGHTING_ENABLED "
            "is off, the week isn't Week 1, or no defense-strength proxy row was "
            "available - lineup_solver.py's optimizer always sends a concrete value, never "
            "omits the field; None is only possible from a non-optimizer caller. Lets the "
            "UI explain a nudge."
        ),
    )
    decision_inputs: Optional[dict] = Field(
        None,
        description=(
            "The VORP numbers that justified this specific swap (add/drop "
            "player vorp_score, matchup_multiplier). Lives on the swap, not the request, "
            "because one request carries a list of swaps and this must stay 1:1 with each "
            "one. Recorded to bot_decisions; never forwarded to the click bot."
        ),
    )


IR_MOVE_KINDS = ("ir", "activate_ir")


class IrMoveInstruction(BaseModel):
    kind: Literal["ir", "activate_ir"] = Field(
        ...,
        description=(
            "'ir' moves player_id into an IR slot; 'activate_ir' moves them out of IR into "
            "slot. One player, nobody promoted."
        ),
    )
    player_id: str = Field(
        ...,
        description="ESPN player id of the player to move. Must be ESPN's, not the internal Sleeper players.player_id - same id-namespace trap as SwapInstruction's ids",
    )
    slot: str = Field(
        ...,
        description="Target slot: IR for 'ir'; any non-IR slot (normally BENCH) for 'activate_ir'",
    )
    player_name: Optional[str] = Field(
        None,
        description="Display name of the player, for the gateway's id-namespace cross-check.",
    )
    decision_inputs: Optional[dict] = Field(
        None,
        description="Why this move was proposed. Recorded to bot_decisions; never forwarded to the click bot.",
    )

    @model_validator(mode="after")
    def _slot_matches_kind(self):
        # Normalized the way the worker resolves slots ("RB1" and "RB" are one ESPN slot).
        # IR eligibility, a full IR slot and "not in IR" are left to the worker, which reads
        # ESPN's live roster; core only has a synced snapshot.
        slot = re.sub(r"\d+$", "", self.slot.strip().upper())
        if not slot:
            raise ValueError("slot is required")
        if self.kind == "ir" and slot != "IR":
            raise ValueError(f"kind 'ir' must target slot IR, got '{self.slot}'")
        if self.kind == "activate_ir" and slot == "IR":
            raise ValueError("kind 'activate_ir' moves a player out of IR, so its slot cannot be IR")
        return self


class SlotMoveInstruction(BaseModel):
    kind: Literal["move"] = Field(
        ...,
        description=(
            "Moves player_id to slot, benching nobody. Used to re-slot a starter who is "
            "staying in the lineup so another player's swap has room: a kept WR leaving FLEX "
            "for a WR slot so an RB can start in FLEX."
        ),
    )
    player_id: str = Field(
        ...,
        description="ESPN player id of the player to move. Must be ESPN's, not the internal Sleeper players.player_id - same id-namespace trap as SwapInstruction's ids",
    )
    slot: str = Field(..., description="Target lineup slot (e.g., RB1, WR2, FLEX). Not IR: that is the 'ir' kind's job")
    player_name: Optional[str] = Field(
        None,
        description="Display name of the player, for the gateway's id-namespace cross-check.",
    )
    decision_inputs: Optional[dict] = Field(
        None,
        description="Why this move was proposed. Recorded to bot_decisions; never forwarded to the click bot.",
    )

    @model_validator(mode="after")
    def _slot_is_not_ir(self):
        slot = re.sub(r"\d+$", "", self.slot.strip().upper())
        if not slot:
            raise ValueError("slot is required")
        if slot == "IR":
            raise ValueError("kind 'move' cannot target IR; use kind 'ir', which checks eligibility")
        return self


def _lineup_entry_tag(value) -> str:
    # A plain Field(discriminator="kind") rejects an entry with no kind even when the swap
    # model defaults it, and every existing caller sends none, so the tag is computed here.
    kind = value.get("kind", "swap") if isinstance(value, dict) else getattr(value, "kind", "swap")
    if kind in IR_MOVE_KINDS:
        return "ir_move"
    return "slot_move" if kind == "move" else kind


LineupEntry = Annotated[
    Union[
        Annotated[SwapInstruction, Tag("swap")],
        Annotated[IrMoveInstruction, Tag("ir_move")],
        Annotated[SlotMoveInstruction, Tag("slot_move")],
    ],
    Discriminator(_lineup_entry_tag),
]


class LineupTriggerPayload(BaseModel):
    team_id: str = Field(
        ..., description="Target local league team identification number"
    )
    optimized_swaps: List[LineupEntry] = Field(
        ...,
        description=(
            "Lineup moves, applied in one ESPN transaction. An entry without kind is a bench + "
            "promote swap; kind 'ir' / 'activate_ir' moves one player into or out of IR; kind "
            "'move' re-slots one starter."
        ),
    )
    idempotency_key: Optional[str] = Field(
        None,
        description=(
            "Stable key for this lineup decision. lineup_solver retries a failed publish "
            "and the launcher retries a failed run, and a retry after an ambiguous failure (read "
            "timeout, reset after send) could otherwise enqueue the same swaps twice. Repeats "
            "within LINEUP_TRIGGER_IDEMPOTENCY_TTL_SECONDS return status 'duplicate'. Optional: "
            "the web UI's manual swaps omit it."
        ),
    )


class WaiverTriggerPayload(BaseModel):
    idempotency_key: Optional[str] = None
    team_id: str = Field(
        ..., description="Target local league team identification number"
    )
    player_id: str = Field(
        ...,
        description="ESPN player id of the free agent to claim. Must be ESPN's, not the internal Sleeper players.player_id - same id-namespace trap DraftPickTriggerPayload guards against",
    )
    name: str = Field(
        ...,
        description="Display name of the player to claim, as expected by the click bot",
    )
    team: str = Field(
        ...,
        description="NFL team abbreviation of the player to claim, for a name+team match against ESPN's own player pool",
    )
    drop_player_id: Optional[str] = Field(
        None,
        description=(
            "ESPN player id of the roster player to drop to open a slot. Optional: an "
            "add-only claim into an already-open bench slot omits this."
        ),
    )
    dry_run: Optional[bool] = Field(
        None,
        description=(
            "Per-request override of the worker's DRY_RUN setting. The web UI sends an "
            "explicit value; omitted (automated triggers) keeps the worker's default."
        ),
    )
    decision_inputs: Optional[dict] = Field(
        None,
        description=(
            "The VORP numbers (and season/week) that justified this claim. "
            "Recorded to bot_decisions; never forwarded to the click bot."
        ),
    )
    # Excluded from the dump so the click bot's message is unchanged; the hold lives in
    # the outbox, not the message.
    after_tracking_id: Optional[str] = Field(
        None,
        exclude=True,
        description=(
            "Tracking id of an IR move (a /trigger/lineup action with a kind 'ir' entry) "
            "that makes room for this add-only claim. The claim is held, not delivered, "
            "until that move is verified on ESPN's roster, and cancelled if it fails or "
            "isn't verified in time. Requires drop_player_id to be omitted."
        ),
    )


class DraftPickTriggerPayload(BaseModel):
    team_id: str = Field(
        ..., description="Target local league team identification number"
    )
    player_id: str = Field(
        ...,
        description="ESPN player id of the recommended draft target. Must be ESPN's, not the internal Sleeper players.player_id: the worker clicks button.Button--draft[data-player-id=...] in the draft room, and the two id spaces overlap numerically, so the wrong namespace silently matches a different player",
    )
    name: str = Field(
        ...,
        description="Display name of the recommended draft target, as expected by the click bot",
    )
    position: str = Field(
        ...,
        description="Player's position, for a name+position+team match against ESPN's own player pool",
    )
    pro_team: str = Field(
        ...,
        description="Player's NFL team abbreviation, for a name+position+team match against ESPN's own player pool",
    )
    idempotency_key: Optional[str] = Field(
        None,
        description=(
            "Stable per-pick key. A publish that fails ambiguously - a read timeout, or a "
            "connection reset after the request was sent - may already have queued a durable "
            "message, so the caller's retry would otherwise enqueue a second draft action for "
            "the same pick and the worker would click twice. Supplying the same key on every "
            "attempt makes the enqueue idempotent. Optional: callers that genuinely want an "
            "independent action (a manual override from the UI, say) simply omit it."
        ),
    )
    league_id: Optional[str] = Field(
        None,
        description=(
            "League this pick belongs to. With pick_number, lets the gateway revalidate "
            "supersession immediately before publishing."
        ),
    )
    pick_number: Optional[int] = Field(
        None,
        description=(
            "Draft slot this target is for. The caller's cancellation flag cannot reach an "
            "attempt already blocked inside requests.post, so a pick landing mid-flight "
            "would otherwise still be enqueued and clicked against a later slot. The "
            "gateway rechecks the listener board's last_processed_pick_number here."
        ),
    )
    expires_at: Optional[float] = Field(
        None,
        description=(
            "Unix timestamp after which this pick must not be enqueued. The caller's HTTP "
            "timeout only stops the caller waiting; it does not cancel this handler, which "
            "can resume from a blocked broker call and queue a click long after the pick "
            "clock has run out - by then ESPN has autodrafted and the click lands on the "
            "next team's pick. Checked immediately before the message is published."
        ),
    )
    mode: Optional[Literal["live", "practice"]] = Field(
        None,
        description=(
            "Practice/live tag for this pick, forwarded to the click bot so it can safely "
            "submit for real in a practice room even when DRY_RUN is unset (which otherwise "
            "defaults to true everywhere, live included). Sourced from the caller's own "
            "context - draft_matrix.py's listener already knows its mode from the Job's own "
            "label/env, and the web UI knows it from the stored draft config - never guessed "
            "downstream, since a live league misidentified as practice would defeat the "
            "point of the safe default."
        ),
    )
    decision_inputs: Optional[dict] = Field(
        None,
        description=(
            "The scarcity-adjusted VORP (and season) that justified this "
            "recommendation. Recorded to bot_decisions; never forwarded to the click bot."
        ),
    )
