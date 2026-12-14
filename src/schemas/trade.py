"""ESPN-id trade offer review and approval contracts."""

from datetime import datetime
from typing import Literal
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator

from src.schemas.espn_ownership import EspnOwnership
from src.schemas.trade_score import TradeScore, TradeScoreRequest

OfferStatus = Literal[
    "awaiting_approval",
    "approval_pending",
    "approved",
    "superseded",
    "dismissed",
    "submit_blocked",
    "dry_run_filled",
    "submitting",
    "submitted",
    "failure",
]


class TradeApprovalRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    approved_by: str = Field(
        min_length=1,
        max_length=200,
        description="Self-reported approver; trade routes have no application-layer authentication.",
    )

    message: str | None = Field(
        None,
        description="Exact message text; changed messages are limited to 1000 characters.",
    )

    @field_validator("message")
    @classmethod
    def nonblank_message(cls, value):
        if value is not None and not value.strip():
            raise ValueError("message must not be blank")
        return value

    @field_validator("approved_by")
    @classmethod
    def nonempty_approver(cls, value):
        value = value.strip()
        if not value:
            raise ValueError("approved_by must not be blank")
        return value


class TradeApprovalResponse(BaseModel):
    offer_key: str
    status: Literal["approved"]
    tracking_id: str
    approved_by: str
    approved_at: datetime
    # The trade-submit launcher run that sends the offer; null for approvals made before
    # approval started a run.
    run_id: str | None = None
    duplicate: bool = False


class TradeDismissRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    dismissed_by: str = Field(
        min_length=1,
        max_length=200,
        description="Self-reported dismisser; trade routes have no application-layer authentication.",
    )

    @field_validator("dismissed_by")
    @classmethod
    def nonempty_dismisser(cls, value):
        value = value.strip()
        if not value:
            raise ValueError("dismissed_by must not be blank")
        return value


class TradeDismissResponse(BaseModel):
    offer_key: str
    reason: Literal["manual", "replaced_by_scan"]
    dismissed_by: str
    dismissed_at: datetime
    duplicate: bool = False


OfferOutcome = Literal[
    "accepted", "declined", "expired", "withdrawn", "vetoed", "cancelled"
]


class OfferResolutionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    outcome: OfferOutcome
    resolved_at: AwareDatetime | None = None
    espn_transaction_id: str | None = Field(default=None, min_length=1, max_length=200)


class OfferResolution(BaseModel):
    outcome: OfferOutcome
    resolved_at: AwareDatetime
    espn_transaction_id: str | None = None


class OfferResolutionResponse(OfferResolution):
    offer_key: str
    duplicate: bool = False


class OfferPlayer(BaseModel):
    espn_id: str
    name: str | None


class OfferPlayerWithEspn(OfferPlayer):
    """Outgoing-offer players only. The incoming inbox shares OfferPlayer and its review token
    binds what the proposer sent, so market data stays off it."""

    espn: EspnOwnership | None = None


class ProposalTarget(BaseModel):
    team_id: str
    # Targets drawn from the precomputed trade-candidate set carry only team_id; the deficit
    # fields exist only when the worker picked the team from a roster deficit.
    position: str | None = None
    deficit: int | None = None
    severity: float | None = None


class ProposalRanking(BaseModel):
    basis: Literal["final_score", "our_lineup_gain"]
    value_per_scored_week: float
    rank: int
    packages_proposed: int
    packages_scored: int
    packages_eligible: int


class PitchEvidence(BaseModel):
    id: str
    path: str
    text: str


class ProposalPitch(BaseModel):
    message: str
    evidence: list[PitchEvidence]
    cited_evidence_ids: list[str]


class ProposalEvaluation(BaseModel):
    """Score evidence the worker stored with a generated proposal. `score` is the verbatim
    POST /v1/trade/score response, and each pitch evidence `path` is a JSON Pointer into it.
    """

    version: Literal["proposal-evaluation-v1"]
    evaluated_at: AwareDatetime
    request: TradeScoreRequest
    score: TradeScore
    target: ProposalTarget
    ranking: ProposalRanking
    pitch: ProposalPitch


class TradeOffer(BaseModel):
    id: int
    status: str
    league_id: str | None
    season: int | None
    executed_at: datetime
    offer_key: str | None = None
    source: str | None = None
    from_team_id: str | None = None
    to_team_id: str | None = None
    incoming_player_ids: list[str] = Field(default_factory=list)
    outgoing_player_ids: list[str] = Field(default_factory=list)
    incoming_players: list[OfferPlayerWithEspn]
    outgoing_players: list[OfferPlayerWithEspn]
    message: str | None = None
    drafted_message: str | None = None
    message_edited: bool = False
    edited_by: str | None = None
    # Set on a counter: the incoming ESPN offer it answers (part of offer_key) and that offer's
    # thread root (tracing only).
    related_transaction_id: str | None = None
    thread_root_id: str | None = None
    approval: dict | None = None
    # Worker-reported end state of a sent offer; null while it is still pending on ESPN.
    resolution: OfferResolution | None = None
    # Advisory only: it is not part of offer_key and is never sent on approval.
    evaluation: ProposalEvaluation | None = None


class TradeOfferList(BaseModel):
    offers: list[TradeOffer]
    limit: int
    offset: int


class TradeEvaluationRequest(BaseModel):
    incoming_player_ids: list[str]
    outgoing_player_ids: list[str]
    season: int
    week: int


class TradeEvaluationResponse(BaseModel):
    incoming_total: float
    outgoing_total: float
    delta_vorp: float
    missing_player_ids: list[str]
