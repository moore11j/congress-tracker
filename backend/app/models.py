# Native annotations avoid repeated SQLAlchemy string evaluation at job startup.
# Qualify date types because some model columns are themselves named date.
import datetime as dt

from datetime import date, datetime, timezone
from typing import Optional

from sqlalchemy import BigInteger, Boolean, CheckConstraint, DateTime, Float, ForeignKey, Index, Text, UniqueConstraint, event, func, inspect, text
from sqlalchemy.orm import Mapped, mapped_column

from app.db import Base


class Member(Base):
    __tablename__ = "members"
    id: Mapped[int] = mapped_column(primary_key=True)
    bioguide_id: Mapped[str] = mapped_column(unique=True, index=True)
    first_name: Mapped[Optional[str]]
    last_name: Mapped[Optional[str]]
    chamber: Mapped[str]
    party: Mapped[Optional[str]]
    state: Mapped[Optional[str]]


class Security(Base):
    __tablename__ = "securities"
    id: Mapped[int] = mapped_column(primary_key=True)
    symbol: Mapped[Optional[str]] = mapped_column(unique=True, index=True)
    name: Mapped[str]
    asset_class: Mapped[str]
    sector: Mapped[Optional[str]]


class IndexMembership(Base):
    __tablename__ = "index_memberships"
    __table_args__ = (
        UniqueConstraint(
            "index_code",
            "symbol",
            "effective_from",
            "source",
            "source_as_of",
            name="uq_index_memberships_version",
        ),
        Index("ix_index_memberships_active_lookup", "index_code", "is_active", "symbol"),
        Index(
            "uq_index_memberships_active_symbol",
            "index_code",
            "symbol",
            unique=True,
            sqlite_where=text("is_active = 1"),
            postgresql_where=text("is_active"),
        ),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    index_code: Mapped[str] = mapped_column(Text, nullable=False)
    symbol: Mapped[str] = mapped_column(Text, nullable=False)
    effective_from: Mapped[dt.date] = mapped_column(nullable=False)
    effective_to: Mapped[Optional[dt.date]]
    source: Mapped[str] = mapped_column(Text, nullable=False)
    source_kind: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_page: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_revision_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    resolved_source_title: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    parser_version: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_as_of: Mapped[dt.date] = mapped_column(nullable=False)
    refreshed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, server_default=text("true"), nullable=False)


class Filing(Base):
    __tablename__ = "filings"
    id: Mapped[int] = mapped_column(primary_key=True)
    member_id: Mapped[int]
    source: Mapped[str]
    filing_date: Mapped[Optional[dt.date]]
    document_url: Mapped[Optional[str]]
    document_hash: Mapped[Optional[str]]


class Transaction(Base):
    __tablename__ = "transactions"
    id: Mapped[int] = mapped_column(primary_key=True)
    filing_id: Mapped[int]
    member_id: Mapped[int]
    security_id: Mapped[Optional[int]]

    owner_type: Mapped[str]
    transaction_type: Mapped[str]
    trade_date: Mapped[Optional[dt.date]]
    report_date: Mapped[Optional[dt.date]]
    amount_range_min: Mapped[Optional[float]]
    amount_range_max: Mapped[Optional[float]]
    description: Mapped[Optional[str]]


class InsiderTransaction(Base):
    __tablename__ = "insider_transactions"
    __table_args__ = (
        Index("ix_insider_transactions_symbol", "symbol"),
        Index("ix_insider_transactions_filing_date", "filing_date"),
        Index("ix_insider_transactions_external_id", "external_id"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    source: Mapped[str]
    external_id: Mapped[str] = mapped_column(unique=True)
    symbol: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    reporting_cik: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    insider_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    transaction_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    role: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    ownership: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    transaction_date: Mapped[Optional[dt.date]]
    filing_date: Mapped[Optional[dt.date]]
    shares: Mapped[Optional[float]]
    price: Mapped[Optional[float]]
    payload_json: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )


class InstitutionalTransaction(Base):
    __tablename__ = "institutional_transactions"
    __table_args__ = (
        Index("ix_institutional_transactions_symbol", "symbol"),
        Index("ix_institutional_transactions_filing_date", "filing_date"),
        Index("ix_institutional_transactions_external_id", "external_id"),
        Index("ix_institutional_transactions_institution_cik", "institution_cik"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    source: Mapped[str]
    external_id: Mapped[str] = mapped_column(unique=True)
    symbol: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    institution_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    institution_cik: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    filing_date: Mapped[Optional[dt.date]]
    report_date: Mapped[Optional[dt.date]]
    shares: Mapped[Optional[float]]
    market_value: Mapped[Optional[float]]
    avg_price: Mapped[Optional[float]]
    change_in_shares: Mapped[Optional[float]]
    change_pct: Mapped[Optional[float]]
    payload_json: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )


class InstitutionalHolder(Base):
    __tablename__ = "institutional_holders"
    __table_args__ = (
        Index("ix_institutional_holders_name", "normalized_holder_name"),
    )

    cik: Mapped[str] = mapped_column(Text, primary_key=True)
    holder_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    normalized_holder_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    holder_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    is_passive_like: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"), nullable=False)
    quality_score: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    latest_filing_date: Mapped[Optional[dt.date]]
    latest_report_year: Mapped[Optional[int]]
    latest_report_quarter: Mapped[Optional[int]]
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class InstitutionalFiling(Base):
    __tablename__ = "institutional_filings"
    __table_args__ = (
        UniqueConstraint("accession_number", name="uq_institutional_filings_accession"),
        UniqueConstraint(
            "cik",
            "report_year",
            "report_quarter",
            "filing_date",
            "form_type",
            name="uq_institutional_filings_period",
        ),
        Index("ix_institutional_filings_cik", "cik"),
        Index("ix_institutional_filings_period", "report_year", "report_quarter"),
        Index("ix_institutional_filings_filing_date", "filing_date"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    cik: Mapped[str] = mapped_column(Text, nullable=False)
    accession_number: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    filing_date: Mapped[dt.date]
    report_year: Mapped[int]
    report_quarter: Mapped[int]
    report_period_end: Mapped[Optional[dt.date]]
    filing_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    form_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    is_amendment: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"), nullable=False)
    superseded_by: Mapped[Optional[int]]
    raw_metadata_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    processed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class InstitutionalPosition(Base):
    __tablename__ = "institutional_positions"
    __table_args__ = (
        UniqueConstraint("filing_id", "normalized_symbol", "cusip", "put_call", name="uq_institutional_positions_filing_security"),
        Index("ix_institutional_positions_symbol", "normalized_symbol"),
        Index("ix_institutional_positions_cik", "cik"),
        Index("ix_institutional_positions_period", "report_year", "report_quarter"),
        Index("ix_institutional_positions_period_cik", "report_year", "report_quarter", "cik"),
        Index("ix_institutional_positions_period_symbol", "report_year", "report_quarter", "normalized_symbol"),
        Index("ix_institutional_positions_filing_date", "filing_date"),
        Index("ix_institutional_positions_cusip", "cusip"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    filing_id: Mapped[int]
    cik: Mapped[str] = mapped_column(Text, nullable=False)
    symbol: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    normalized_symbol: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    cusip: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    issuer_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    shares: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    value_usd: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    put_call: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    investment_discretion: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    voting_authority: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    portfolio_weight: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    ownership_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    report_year: Mapped[int]
    report_quarter: Mapped[int]
    filing_date: Mapped[dt.date]
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class InstitutionalPositionChange(Base):
    __tablename__ = "institutional_position_changes"
    __table_args__ = (
        UniqueConstraint(
            "cik",
            "normalized_symbol",
            "cusip",
            "report_year",
            "report_quarter",
            "change_type",
            name="uq_institutional_position_changes_period",
        ),
        Index("ix_institutional_position_changes_symbol", "normalized_symbol"),
        Index("ix_institutional_position_changes_cik", "cik"),
        Index("ix_institutional_position_changes_period", "report_year", "report_quarter"),
        Index("ix_institutional_position_changes_period_symbol", "report_year", "report_quarter", "normalized_symbol"),
        Index("ix_institutional_position_changes_filing_date", "filing_date"),
        Index("ix_institutional_position_changes_materiality", "materiality_score"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    cik: Mapped[str] = mapped_column(Text, nullable=False)
    holder_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    symbol: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    normalized_symbol: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    cusip: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    report_year: Mapped[int]
    report_quarter: Mapped[int]
    filing_date: Mapped[dt.date]
    prev_shares: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    curr_shares: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    shares_delta: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    shares_delta_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    prev_value_usd: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    curr_value_usd: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    value_delta_usd: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    value_delta_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    prev_portfolio_weight: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    curr_portfolio_weight: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    portfolio_weight_delta: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    prev_ownership_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    curr_ownership_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    ownership_pct_delta: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    change_type: Mapped[str] = mapped_column(Text, nullable=False)
    direction: Mapped[str] = mapped_column(Text, default="neutral", server_default="neutral", nullable=False)
    materiality_score: Mapped[float] = mapped_column(Float, default=0.0, server_default=text("0.0"), nullable=False)
    holder_quality_weight: Mapped[float] = mapped_column(Float, default=1.0, server_default=text("1.0"), nullable=False)
    passive_adjusted_score: Mapped[float] = mapped_column(Float, default=0.0, server_default=text("0.0"), nullable=False)
    is_material: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class InstitutionalSymbolSummary(Base):
    __tablename__ = "institutional_symbol_summary"
    __table_args__ = (
        UniqueConstraint("normalized_symbol", "report_year", "report_quarter", name="uq_institutional_symbol_summary_period"),
        Index("ix_institutional_symbol_summary_symbol", "normalized_symbol"),
        Index("ix_institutional_symbol_summary_period", "report_year", "report_quarter"),
        Index("ix_institutional_symbol_summary_latest_filing", "latest_filing_date"),
        Index("ix_institutional_symbol_summary_materiality", "materiality_score"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    symbol: Mapped[str] = mapped_column(Text, nullable=False)
    normalized_symbol: Mapped[str] = mapped_column(Text, nullable=False)
    report_year: Mapped[int]
    report_quarter: Mapped[int]
    latest_filing_date: Mapped[Optional[dt.date]]
    total_holders: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    holders_increased: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    holders_reduced: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    new_positions: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    exits: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    unchanged_holders: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    total_value_usd: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    net_value_delta_usd: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    net_shares_delta: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    institutional_ownership_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    put_call_ratio: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    accumulation_score: Mapped[float] = mapped_column(Float, default=0.0, server_default=text("0.0"), nullable=False)
    distribution_score: Mapped[float] = mapped_column(Float, default=0.0, server_default=text("0.0"), nullable=False)
    direction: Mapped[str] = mapped_column(Text, default="neutral", server_default="neutral", nullable=False)
    materiality_score: Mapped[float] = mapped_column(Float, default=0.0, server_default=text("0.0"), nullable=False)
    top_accumulators_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    top_reducers_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    generated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class InstitutionalActivityEvent(Base):
    __tablename__ = "institutional_activity_events"
    __table_args__ = (
        UniqueConstraint(
            "normalized_symbol",
            "cik",
            "event_type",
            "report_year",
            "report_quarter",
            name="uq_institutional_activity_events_period",
        ),
        Index("ix_institutional_activity_events_symbol", "normalized_symbol"),
        Index("ix_institutional_activity_events_filing_date", "filing_date"),
        Index("ix_institutional_activity_events_materiality", "materiality_score"),
        Index("ix_institutional_activity_events_type", "event_type"),
        Index("ix_institutional_activity_events_direction", "direction"),
        Index("ix_institutional_activity_events_feed_visible", "feed_visible"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    symbol: Mapped[str] = mapped_column(Text, nullable=False)
    normalized_symbol: Mapped[str] = mapped_column(Text, nullable=False)
    cik: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    holder_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    event_type: Mapped[str] = mapped_column(Text, nullable=False)
    direction: Mapped[str] = mapped_column(Text, default="neutral", server_default="neutral", nullable=False)
    title: Mapped[str] = mapped_column(Text, nullable=False)
    summary: Mapped[str] = mapped_column(Text, nullable=False)
    filing_date: Mapped[dt.date]
    report_year: Mapped[int]
    report_quarter: Mapped[int]
    reported_value_usd: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    value_delta_usd: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    ownership_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    holder_breadth: Mapped[Optional[int]]
    materiality_score: Mapped[float] = mapped_column(Float, default=0.0, server_default=text("0.0"), nullable=False)
    confirmation_score: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    freshness_status: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_label: Mapped[str] = mapped_column(Text, default="Institutional Activity", server_default="Institutional Activity", nullable=False)
    pro_required: Mapped[bool] = mapped_column(Boolean, default=True, server_default=text("true"), nullable=False)
    feed_visible: Mapped[bool] = mapped_column(Boolean, default=True, server_default=text("true"), nullable=False)
    metadata_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class InstitutionalIndustrySummary(Base):
    __tablename__ = "institutional_industry_summary"
    __table_args__ = (
        UniqueConstraint("industry", "sector", "report_year", "report_quarter", name="uq_institutional_industry_summary_period"),
        Index("ix_institutional_industry_summary_industry", "industry"),
        Index("ix_institutional_industry_summary_period", "report_year", "report_quarter"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    industry: Mapped[str] = mapped_column(Text, nullable=False)
    sector: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    report_year: Mapped[int]
    report_quarter: Mapped[int]
    total_value_usd: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    net_value_delta_usd: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    accumulation_score: Mapped[float] = mapped_column(Float, default=0.0, server_default=text("0.0"), nullable=False)
    distribution_score: Mapped[float] = mapped_column(Float, default=0.0, server_default=text("0.0"), nullable=False)
    direction: Mapped[str] = mapped_column(Text, default="neutral", server_default="neutral", nullable=False)
    generated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class InstitutionalHolderIndustryBreakdown(Base):
    __tablename__ = "institutional_holder_industry_breakdown"
    __table_args__ = (
        UniqueConstraint("cik", "report_year", "report_quarter", "industry", "sector", name="uq_institutional_holder_industry_period"),
        Index("ix_institutional_holder_industry_cik", "cik"),
        Index("ix_institutional_holder_industry_period", "report_year", "report_quarter"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    cik: Mapped[str] = mapped_column(Text, nullable=False)
    report_year: Mapped[int]
    report_quarter: Mapped[int]
    industry: Mapped[str] = mapped_column(Text, nullable=False)
    sector: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    value_usd: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    weight_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    generated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class InstitutionalHolderPerformanceMetric(Base):
    __tablename__ = "institutional_holder_performance_metrics"
    __table_args__ = (
        UniqueConstraint("cik", "metric_key", name="uq_institutional_holder_performance_metric"),
        Index("ix_institutional_holder_performance_cik", "cik"),
        Index("ix_institutional_holder_performance_generated_on", "generated_on"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    cik: Mapped[str] = mapped_column(Text, nullable=False)
    holder_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    metric_key: Mapped[str] = mapped_column(Text, nullable=False)
    label: Mapped[str] = mapped_column(Text, nullable=False)
    return_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    coverage_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    start_date: Mapped[Optional[dt.date]]
    end_date: Mapped[Optional[dt.date]]
    price_basis: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    minimum_coverage_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    status: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    report_year: Mapped[Optional[int]]
    report_quarter: Mapped[Optional[int]]
    report_period: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    report_period_end: Mapped[Optional[dt.date]]
    basis: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    position_count: Mapped[Optional[int]]
    covered_value_usd: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    quality_score: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    note: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    generated_on: Mapped[dt.date] = mapped_column(nullable=False)
    generated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class Watchlist(Base):
    __tablename__ = "watchlists"
    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(unique=True)
    owner_user_id: Mapped[Optional[int]]


class WatchlistItem(Base):
    __tablename__ = "watchlist_items"
    __table_args__ = (
        UniqueConstraint("watchlist_id", "security_id", name="uq_watchlist_items_scope"),
        UniqueConstraint("watchlist_id", "target_type", "target_value", name="uq_watchlist_items_target_scope"),
        Index("ix_watchlist_items_watchlist_security", "watchlist_id", "security_id"),
        Index("ix_watchlist_items_security_id", "security_id"),
        Index("ix_watchlist_items_watchlist_target", "watchlist_id", "target_type", "target_value"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    watchlist_id: Mapped[int]
    security_id: Mapped[Optional[int]] = mapped_column(nullable=True)
    target_type: Mapped[str] = mapped_column(Text, default="ticker", server_default="ticker", nullable=False)
    target_value: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    target_label: Mapped[Optional[str]] = mapped_column(Text, nullable=True)


class WatchlistViewState(Base):
    __tablename__ = "watchlist_view_states"
    watchlist_id: Mapped[int] = mapped_column(primary_key=True)
    last_seen_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class ResearchSourceDocument(Base):
    """Company-level source identity and extraction state. Raw licensed text stays outside this table."""

    __tablename__ = "research_source_documents"
    __table_args__ = (
        UniqueConstraint("source_provider", "external_id", name="uq_research_source_documents_provider_external"),
        CheckConstraint("processing_status IN ('pending','processing','processed','failed','skipped')", name="ck_research_source_document_status"),
        Index("ix_research_source_documents_security_published", "security_id", "published_at"),
        Index("ix_research_source_documents_processing", "processing_status", "updated_at"),
        Index("ix_research_source_documents_content_hash", "content_hash"),
    )

    id: Mapped[str] = mapped_column(Text, primary_key=True)
    security_id: Mapped[int] = mapped_column(nullable=False)
    document_type: Mapped[str] = mapped_column(Text, nullable=False)
    source_provider: Mapped[str] = mapped_column(Text, nullable=False)
    external_id: Mapped[str] = mapped_column(Text, nullable=False)
    title: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    published_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    period_end: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    filing_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    content_hash: Mapped[str] = mapped_column(Text, nullable=False)
    processing_status: Mapped[str] = mapped_column(Text, default="pending", server_default="pending", nullable=False)
    processing_version: Mapped[str] = mapped_column(Text, nullable=False)
    last_processed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    failure_reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)


class ResearchSourceCoverage(Base):
    """Public acquisition status; no user or thesis content."""
    __tablename__ = "research_source_coverage"
    __table_args__ = (Index("ix_research_coverage_attempt", "last_attempt_at"),)
    security_id: Mapped[int] = mapped_column(primary_key=True)
    source_type: Mapped[str] = mapped_column(Text, primary_key=True)
    status: Mapped[str] = mapped_column(Text, default="pending", nullable=False)
    last_attempt_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    last_success_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    documents_seen: Mapped[int] = mapped_column(default=0, nullable=False)
    failure_reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)


class ResearchExtractionChunk(Base):
    """Validated results for resumable document sections; source prose is not retained."""
    __tablename__ = "research_extraction_chunks"
    document_id: Mapped[str] = mapped_column(Text, primary_key=True)
    revision_hash: Mapped[str] = mapped_column(Text, primary_key=True)
    processing_version: Mapped[str] = mapped_column(Text, primary_key=True)
    part: Mapped[int] = mapped_column(primary_key=True)
    result_json: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class ResearchEvidenceEvent(Base):
    """Normalized company-level facts. These never contain a user, thesis, or thesis-health state."""

    __tablename__ = "research_evidence_events"
    __table_args__ = (
        UniqueConstraint("content_hash", name="uq_research_evidence_events_content_hash"),
        CheckConstraint("category IN ('financial','government_contract','ownership','walnut_signal','company_operations','product_commercial','management_guidance','m_and_a','other_material_company_event')", name="ck_research_evidence_event_category"),
        CheckConstraint("event_type IN ('metric_increased','metric_decreased','growth_accelerated','growth_decelerated','margin_expanded','margin_compressed','contract_awarded','contract_modified','insider_purchase','insider_sale','institutional_position_increased','institutional_position_decreased','institutional_position_opened','institutional_position_closed','confirmation_strengthened','confirmation_weakened','confirmation_direction_changed','cross_source_alignment_changed','guidance_raised','guidance_lowered','product_launch','product_delay','commercial_milestone','operational_milestone','operational_setback','customer_win','customer_loss','supply_constraint','supply_relief','pricing_increased','pricing_decreased','m_and_a_announced','m_and_a_completed','regulatory_approval','regulatory_setback')", name="ck_research_evidence_event_type"),
        CheckConstraint("direction IN ('positive','negative','neutral','mixed','unknown')", name="ck_research_evidence_event_direction"),
        CheckConstraint("confidence IN ('high','medium','low')", name="ck_research_evidence_event_confidence"),
        CheckConstraint("materiality IN ('low','medium','high')", name="ck_research_evidence_event_materiality"),
        Index("ix_research_evidence_events_security_event_date", "security_id", "event_date"),
        Index("ix_research_evidence_events_security_created", "security_id", "created_at"),
        Index("ix_research_evidence_events_security_category_date", "security_id", "category", "event_date"),
        Index("ix_research_evidence_events_security_type_date", "security_id", "event_type", "event_date"),
        Index("ix_research_evidence_events_source", "source_provider", "source_id"),
        Index("ix_research_evidence_events_source_document", "source_document_id"),
    )

    id: Mapped[str] = mapped_column(Text, primary_key=True)
    security_id: Mapped[int] = mapped_column(nullable=False)
    event_type: Mapped[str] = mapped_column(Text, nullable=False)
    category: Mapped[str] = mapped_column(Text, nullable=False)
    subject: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    metric: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    direction: Mapped[str] = mapped_column(Text, nullable=False)
    magnitude: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    unit: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    period: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    previous_value: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    current_value: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    expected_value: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    actual_value: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    previous_text: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    current_text: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    event_date: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    effective_date: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    published_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    source_type: Mapped[str] = mapped_column(Text, nullable=False)
    source_provider: Mapped[str] = mapped_column(Text, nullable=False)
    source_id: Mapped[str] = mapped_column(Text, nullable=False)
    source_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_document_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_locator: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    headline: Mapped[str] = mapped_column(Text, nullable=False)
    summary: Mapped[str] = mapped_column(Text, nullable=False)
    evidence_excerpt: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    watch_item: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_revision_hash: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    superseded_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    confidence: Mapped[str] = mapped_column(Text, nullable=False)
    materiality: Mapped[str] = mapped_column(Text, nullable=False)
    extraction_method: Mapped[str] = mapped_column(Text, nullable=False)
    model_version: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    prompt_version: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    schema_version: Mapped[str] = mapped_column(Text, nullable=False)
    processing_version: Mapped[str] = mapped_column(Text, nullable=False)
    content_hash: Mapped[str] = mapped_column(Text, nullable=False)
    related_event_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)


class ResearchClaimEvidenceMatch(Base):
    """Private claim-level interpretation of one immutable global Evidence Event."""

    __tablename__ = "research_claim_evidence_matches"
    __table_args__ = (
        UniqueConstraint("claim_id", "evidence_event_id", "matching_version", name="uq_research_claim_evidence_match_pair"),
        CheckConstraint("relationship IN ('supports','contradicts','related','potential_invalidator')", name="ck_research_claim_match_relationship"),
        CheckConstraint("relevance IN ('high','medium','low')", name="ck_research_claim_match_relevance"),
        CheckConstraint("confidence IN ('high','medium','low')", name="ck_research_claim_match_confidence"),
        CheckConstraint("match_method IN ('deterministic','semantic','hybrid','manual')", name="ck_research_claim_match_method"),
        Index("ix_research_claim_matches_user_thesis_created", "user_id", "thesis_id", "created_at"),
        Index("ix_research_claim_matches_claim_created", "claim_id", "created_at"),
        Index("ix_research_claim_matches_relationship_created", "relationship", "created_at"),
        Index("ix_research_claim_matches_evidence", "evidence_event_id"),
    )

    id: Mapped[str] = mapped_column(Text, primary_key=True)
    user_id: Mapped[int] = mapped_column(nullable=False)
    thesis_id: Mapped[str] = mapped_column(Text, nullable=False)
    claim_id: Mapped[str] = mapped_column(Text, nullable=False)
    evidence_event_id: Mapped[str] = mapped_column(Text, nullable=False)
    relationship: Mapped[str] = mapped_column(Text, nullable=False)
    relevance: Mapped[str] = mapped_column(Text, nullable=False)
    confidence: Mapped[str] = mapped_column(Text, nullable=False)
    reason: Mapped[str] = mapped_column(Text, nullable=False)
    match_method: Mapped[str] = mapped_column(Text, nullable=False)
    claim_snapshot_json: Mapped[str] = mapped_column(Text, nullable=False)
    evidence_snapshot_json: Mapped[str] = mapped_column(Text, nullable=False)
    model_version: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    prompt_version: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    schema_version: Mapped[str] = mapped_column(Text, nullable=False)
    matching_version: Mapped[str] = mapped_column(Text, nullable=False)
    matching_hash: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)


class ResearchClaimMatchCheckpoint(Base):
    """Private no-match checkpoint prevents repeat semantic calls for unchanged pairs."""

    __tablename__ = "research_claim_match_checkpoints"
    __table_args__ = (
        UniqueConstraint("claim_id", "evidence_event_id", "matching_version", name="uq_research_claim_match_checkpoint_pair"),
        CheckConstraint("outcome IN ('unrelated','filtered')", name="ck_research_claim_match_checkpoint_outcome"),
        Index("ix_research_claim_match_checkpoints_thesis", "thesis_id", "created_at"),
        Index("ix_research_claim_match_checkpoints_hash", "matching_hash", unique=True),
    )

    id: Mapped[str] = mapped_column(Text, primary_key=True)
    user_id: Mapped[int] = mapped_column(nullable=False)
    thesis_id: Mapped[str] = mapped_column(Text, nullable=False)
    claim_id: Mapped[str] = mapped_column(Text, nullable=False)
    evidence_event_id: Mapped[str] = mapped_column(Text, nullable=False)
    outcome: Mapped[str] = mapped_column(Text, nullable=False)
    matching_hash: Mapped[str] = mapped_column(Text, nullable=False)
    matching_version: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)


class ResearchInvalidatorEvidenceMatch(Base):
    """Private candidate relationship only; it never changes thesis state in Phase 3."""

    __tablename__ = "research_invalidator_evidence_matches"
    __table_args__ = (
        UniqueConstraint("invalidator_id", "evidence_event_id", "matching_version", name="uq_research_invalidator_evidence_match_pair"),
        CheckConstraint("relationship = 'potential_invalidator'", name="ck_research_invalidator_match_relationship"),
        CheckConstraint("confidence IN ('high','medium','low')", name="ck_research_invalidator_match_confidence"),
        CheckConstraint("match_method IN ('deterministic','semantic','hybrid','manual')", name="ck_research_invalidator_match_method"),
        Index("ix_research_invalidator_matches_user_thesis_created", "user_id", "thesis_id", "created_at"),
        Index("ix_research_invalidator_matches_invalidator", "invalidator_id", "created_at"),
        Index("ix_research_invalidator_matches_evidence", "evidence_event_id"),
    )

    id: Mapped[str] = mapped_column(Text, primary_key=True)
    user_id: Mapped[int] = mapped_column(nullable=False)
    thesis_id: Mapped[str] = mapped_column(Text, nullable=False)
    invalidator_id: Mapped[str] = mapped_column(Text, nullable=False)
    evidence_event_id: Mapped[str] = mapped_column(Text, nullable=False)
    relationship: Mapped[str] = mapped_column(Text, default="potential_invalidator", server_default="potential_invalidator", nullable=False)
    confidence: Mapped[str] = mapped_column(Text, nullable=False)
    reason: Mapped[str] = mapped_column(Text, nullable=False)
    match_method: Mapped[str] = mapped_column(Text, nullable=False)
    invalidator_snapshot_json: Mapped[str] = mapped_column(Text, nullable=False)
    evidence_snapshot_json: Mapped[str] = mapped_column(Text, nullable=False)
    model_version: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    prompt_version: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    schema_version: Mapped[str] = mapped_column(Text, nullable=False)
    matching_version: Mapped[str] = mapped_column(Text, nullable=False)
    matching_hash: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)


class ResearchThesis(Base):
    """Private, user-owned research memory. Phase 1 stores structure only."""

    __tablename__ = "research_theses"
    __table_args__ = (
        CheckConstraint("orientation IN ('bullish', 'bearish', 'neutral')", name="ck_research_theses_orientation"),
        CheckConstraint("status IN ('draft', 'active', 'paused', 'archived')", name="ck_research_theses_status"),
        CheckConstraint("source_type IN ('walnut_suggested', 'template', 'custom')", name="ck_research_theses_source_type"),
        Index("ix_research_theses_user_status_updated", "user_id", "status", "updated_at"),
        Index("ix_research_theses_user_security_status", "user_id", "security_id", "status"),
    )

    id: Mapped[str] = mapped_column(Text, primary_key=True)
    user_id: Mapped[int] = mapped_column(nullable=False)
    security_id: Mapped[int] = mapped_column(nullable=False)
    ticker_at_creation: Mapped[str] = mapped_column(Text, nullable=False)
    title: Mapped[str] = mapped_column(Text, nullable=False)
    original_text: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    summary: Mapped[str] = mapped_column(Text, nullable=False)
    orientation: Mapped[str] = mapped_column(Text, nullable=False)
    target_horizon: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    status: Mapped[str] = mapped_column(Text, default="draft", server_default="draft", nullable=False)
    source_type: Mapped[str] = mapped_column(Text, nullable=False)
    template_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)
    started_monitoring_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    paused_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)


class ResearchThesisMarketBaseline(Base):
    """Creation-time market context; edits and activation never reset it."""
    __tablename__ = "research_thesis_market_baselines"

    thesis_id: Mapped[str] = mapped_column(Text, primary_key=True)
    payload_json: Mapped[str] = mapped_column(Text, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class ResearchThesisClaim(Base):
    __tablename__ = "research_thesis_claims"
    __table_args__ = (
        CheckConstraint("monitoring_mode IN ('structured_metric', 'event', 'semantic', 'hybrid', 'manual')", name="ck_research_claims_mode"),
        CheckConstraint("coverage_level IN ('fully_monitored', 'partially_monitored', 'news_monitored', 'manual_review_required')", name="ck_research_claims_coverage"),
        Index("ix_research_claims_thesis", "thesis_id", "importance"),
    )

    id: Mapped[str] = mapped_column(Text, primary_key=True)
    thesis_id: Mapped[str] = mapped_column(Text, nullable=False)
    claim_type: Mapped[str] = mapped_column(Text, nullable=False)
    subject: Mapped[str] = mapped_column(Text, nullable=False)
    metric: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    expected_direction: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    expected_magnitude: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    expected_timeframe: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    importance: Mapped[str] = mapped_column(Text, default="medium", server_default="medium", nullable=False)
    monitoring_mode: Mapped[str] = mapped_column(Text, nullable=False)
    coverage_level: Mapped[str] = mapped_column(Text, nullable=False)
    user_confirmed: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)


class ResearchThesisCatalyst(Base):
    __tablename__ = "research_thesis_catalysts"
    __table_args__ = (Index("ix_research_catalysts_thesis", "thesis_id", "importance"),)
    id: Mapped[str] = mapped_column(Text, primary_key=True)
    thesis_id: Mapped[str] = mapped_column(Text, nullable=False)
    title: Mapped[str] = mapped_column(Text, nullable=False)
    catalyst_type: Mapped[str] = mapped_column(Text, nullable=False)
    expected_date: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    expected_window_start: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    expected_window_end: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    status: Mapped[str] = mapped_column(Text, default="upcoming", server_default="upcoming", nullable=False)
    monitoring_mode: Mapped[str] = mapped_column(Text, default="manual", server_default="manual", nullable=False)
    importance: Mapped[str] = mapped_column(Text, default="medium", server_default="medium", nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)


class ResearchThesisRisk(Base):
    __tablename__ = "research_thesis_risks"
    __table_args__ = (Index("ix_research_risks_thesis", "thesis_id", "severity"),)
    id: Mapped[str] = mapped_column(Text, primary_key=True)
    thesis_id: Mapped[str] = mapped_column(Text, nullable=False)
    title: Mapped[str] = mapped_column(Text, nullable=False)
    risk_type: Mapped[str] = mapped_column(Text, nullable=False)
    severity: Mapped[str] = mapped_column(Text, default="medium", server_default="medium", nullable=False)
    monitoring_mode: Mapped[str] = mapped_column(Text, default="manual", server_default="manual", nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)


class ResearchThesisInvalidator(Base):
    __tablename__ = "research_thesis_invalidators"
    __table_args__ = (Index("ix_research_invalidators_thesis", "thesis_id", "severity"),)
    id: Mapped[str] = mapped_column(Text, primary_key=True)
    thesis_id: Mapped[str] = mapped_column(Text, nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False)
    condition_type: Mapped[str] = mapped_column(Text, nullable=False)
    metric: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    operator: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    threshold: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    time_window: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    severity: Mapped[str] = mapped_column(Text, default="high", server_default="high", nullable=False)
    monitoring_mode: Mapped[str] = mapped_column(Text, default="manual", server_default="manual", nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)


class TickerThesisSuggestion(Base):
    __tablename__ = "ticker_thesis_suggestions"
    __table_args__ = (
        UniqueConstraint("security_id", "suggestion_type", "evidence_state_hash", "prompt_version", "schema_version", name="uq_ticker_thesis_suggestions_evidence"),
        Index("ix_ticker_thesis_suggestions_lookup", "security_id", "evidence_state_hash", "expires_at"),
    )
    id: Mapped[str] = mapped_column(Text, primary_key=True)
    security_id: Mapped[int] = mapped_column(nullable=False)
    suggestion_type: Mapped[str] = mapped_column(Text, nullable=False)
    title: Mapped[str] = mapped_column(Text, nullable=False)
    summary: Mapped[str] = mapped_column(Text, nullable=False)
    orientation: Mapped[str] = mapped_column(Text, nullable=False)
    evidence_basis_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    structured_thesis_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    evidence_state_hash: Mapped[str] = mapped_column(Text, nullable=False)
    model_version: Mapped[str] = mapped_column(Text, nullable=False)
    prompt_version: Mapped[str] = mapped_column(Text, nullable=False)
    schema_version: Mapped[str] = mapped_column(Text, nullable=False)
    generated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    expires_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class WatchlistAlertRule(Base):
    """Structured, user-owned custom monitoring rule; never executable user code."""

    __tablename__ = "watchlist_alert_rules"
    __table_args__ = (
        Index("ix_watchlist_alert_rules_owner_watchlist", "user_id", "watchlist_id", "updated_at"),
        Index("ix_watchlist_alert_rules_active", "enabled", "watchlist_id"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    user_id: Mapped[int] = mapped_column(nullable=False)
    watchlist_id: Mapped[int] = mapped_column(nullable=False)
    name: Mapped[str] = mapped_column(Text, nullable=False)
    enabled: Mapped[bool] = mapped_column(Boolean, default=True, server_default=text("true"), nullable=False)
    scope_type: Mapped[str] = mapped_column(Text, default="any_watchlist_ticker", server_default="any_watchlist_ticker", nullable=False)
    scope_ticker: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    match_type: Mapped[str] = mapped_column(Text, default="all", server_default="all", nullable=False)
    conditions_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    delivery: Mapped[str] = mapped_column(Text, default="immediate", server_default="immediate", nullable=False)
    last_triggered_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    last_triggered_ticker: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now())


class WatchlistAlertRuleState(Base):
    """Per-rule, per-ticker evaluation state used for transition triggering and dedupe."""

    __tablename__ = "watchlist_alert_rule_states"
    __table_args__ = (
        UniqueConstraint("rule_id", "ticker", name="uq_watchlist_alert_rule_state_scope"),
        Index("ix_watchlist_alert_rule_states_rule", "rule_id", "last_evaluated_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    rule_id: Mapped[int] = mapped_column(nullable=False)
    ticker: Mapped[str] = mapped_column(Text, nullable=False)
    previous_result: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"), nullable=False)
    current_result: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"), nullable=False)
    last_evaluated_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    last_triggered_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    dedupe_key: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    values_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)


class WatchlistAlertRuleTrigger(Base):
    """Durable trigger evidence for inbox, digest, and email delivery."""

    __tablename__ = "watchlist_alert_rule_triggers"
    __table_args__ = (
        UniqueConstraint("rule_id", "ticker", "dedupe_key", name="uq_watchlist_alert_rule_trigger_dedupe"),
        Index("ix_watchlist_alert_rule_triggers_user_created", "user_id", "created_at"),
        Index("ix_watchlist_alert_rule_triggers_rule_created", "rule_id", "created_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    user_id: Mapped[int] = mapped_column(nullable=False)
    rule_id: Mapped[int] = mapped_column(nullable=False)
    watchlist_id: Mapped[int] = mapped_column(nullable=False)
    ticker: Mapped[str] = mapped_column(Text, nullable=False)
    dedupe_key: Mapped[str] = mapped_column(Text, nullable=False)
    title: Mapped[str] = mapped_column(Text, nullable=False)
    body: Mapped[str] = mapped_column(Text, nullable=False)
    conditions_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class MonitoringSourcePreference(Base):
    """Per-user opt-out state for a monitored source.

    Monitoring eligibility is otherwise derived from a user's plan and owned
    sources.  A row is only needed when the user explicitly stops monitoring a
    source, so it must not be confused with the underlying object or its email
    delivery subscription.
    """

    __tablename__ = "monitoring_source_preferences"
    __table_args__ = (
        UniqueConstraint("user_id", "source_type", "source_id", name="uq_monitoring_source_preference"),
        Index("ix_monitoring_source_preferences_user_enabled", "user_id", "is_monitored"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    user_id: Mapped[int]
    source_type: Mapped[str] = mapped_column(Text)
    source_id: Mapped[str] = mapped_column(Text)
    is_monitored: Mapped[bool] = mapped_column(Boolean, default=True, server_default=text("true"), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class InstitutionalIngestJobState(Base):
    __tablename__ = "institutional_ingest_job_state"
    __table_args__ = (Index("ix_institutional_ingest_job_state_status", "last_status"),)

    job_name: Mapped[str] = mapped_column(Text, primary_key=True)
    enabled: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"), nullable=False)
    cursor_page: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    limit: Mapped[int] = mapped_column(default=25, server_default=text("25"), nullable=False)
    pages_per_run: Mapped[int] = mapped_column(default=2, server_default=text("2"), nullable=False)
    max_filings_per_run: Mapped[int] = mapped_column(default=25, server_default=text("25"), nullable=False)
    first_empty_page: Mapped[Optional[int]]
    last_started_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    last_finished_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    last_status: Mapped[str] = mapped_column(Text, default="idle", server_default="idle", nullable=False)
    last_error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    metadata_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    total_pages_scanned: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    total_filings_processed: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    total_position_rows: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    total_activity_events: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    total_feed_events: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class InstitutionalIngestJobRun(Base):
    __tablename__ = "institutional_ingest_job_runs"
    __table_args__ = (
        Index("ix_institutional_ingest_job_runs_job_started", "job_name", "started_at"),
        Index("ix_institutional_ingest_job_runs_status", "status"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    job_name: Mapped[str] = mapped_column(Text, nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    finished_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    start_page: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    pages_requested: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    pages_scanned: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    limit: Mapped[int] = mapped_column(default=25, server_default=text("25"), nullable=False)
    max_filings: Mapped[int] = mapped_column(default=25, server_default=text("25"), nullable=False)
    scanned: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    parsed: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    parse_failed: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    already_processed_skipped: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    processed_filings: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    empty_extract_retryable: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    empty_extract_processed_no_holdings: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    skipped: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    errors: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    position_rows: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    position_changes: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    summaries: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    activity_events: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    feed_events: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    first_empty_page_seen: Mapped[Optional[int]]
    next_cursor_page: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    error_message: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    metadata_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)


class ConfirmationMonitoringSnapshot(Base):
    __tablename__ = "confirmation_monitoring_snapshots"
    __table_args__ = (
        Index(
            "ix_confirmation_monitoring_snapshot_scope",
            "user_id",
            "watchlist_id",
            "ticker",
            unique=True,
        ),
        Index("ix_confirmation_monitoring_snapshot_observed", "observed_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    user_id: Mapped[int]
    watchlist_id: Mapped[int]
    ticker: Mapped[str] = mapped_column(Text)
    score: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    band: Mapped[str] = mapped_column(Text, default="inactive", server_default="inactive")
    direction: Mapped[str] = mapped_column(Text, default="neutral", server_default="neutral")
    source_count: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    status: Mapped[str] = mapped_column(Text, default="Inactive", server_default="Inactive")
    source_states_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}")
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class ConfirmationMonitoringEvent(Base):
    __tablename__ = "confirmation_monitoring_events"
    __table_args__ = (
        Index("ix_confirmation_monitoring_events_watchlist_created", "user_id", "watchlist_id", "created_at"),
        Index(
            "ix_confirmation_monitoring_events_dedupe",
            "user_id",
            "watchlist_id",
            "ticker",
            "event_type",
            "created_at",
        ),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    user_id: Mapped[int]
    watchlist_id: Mapped[int]
    ticker: Mapped[str] = mapped_column(Text)
    event_type: Mapped[str] = mapped_column(Text)
    title: Mapped[str] = mapped_column(Text)
    body: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    score_before: Mapped[Optional[int]]
    score_after: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    band_before: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    band_after: Mapped[str] = mapped_column(Text)
    direction_before: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    direction_after: Mapped[str] = mapped_column(Text)
    source_count_before: Mapped[Optional[int]]
    source_count_after: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    payload_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )


class UserAccount(Base):
    __tablename__ = "user_accounts"
    __table_args__ = (
        Index("ix_user_accounts_email", "email", unique=True),
        Index("ix_user_accounts_stripe_customer", "stripe_customer_id", unique=True),
        Index("ix_user_accounts_stripe_subscription", "stripe_subscription_id", unique=True),
        Index("ix_user_accounts_created_at", "created_at"),
        Index("ix_user_accounts_last_seen_at", "last_seen_at"),
        Index("ix_user_accounts_subscription_status", "subscription_status"),
        Index("ix_user_accounts_deleted_at", "deleted_at"),
        Index("ix_user_accounts_reactivation_token", "reactivation_token_hash", unique=True),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    email: Mapped[str] = mapped_column(Text, nullable=False)
    original_email: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    first_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    last_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    country: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    state_province: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    postal_code: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    city: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    address_line1: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    address_line2: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    auth_provider: Mapped[str] = mapped_column(Text, default="email", server_default="email")
    google_sub: Mapped[Optional[str]] = mapped_column(Text, nullable=True, unique=True)
    avatar_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    password_hash: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    password_reset_token_hash: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    password_reset_expires_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    email_verified_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    email_verification_token_hash: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    email_verification_expires_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    reactivation_token_hash: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    reactivation_expires_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    role: Mapped[str] = mapped_column(Text, default="user", server_default="user")
    entitlement_tier: Mapped[str] = mapped_column(Text, default="free", server_default="free")
    manual_tier_override: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    monthly_price_override: Mapped[Optional[int]]
    annual_price_override: Mapped[Optional[int]]
    override_currency: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    override_note: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    is_suspended: Mapped[bool] = mapped_column(default=False, server_default=text("false"))
    stripe_customer_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    stripe_subscription_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    stripe_price_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    current_plan_amount_cents: Mapped[Optional[int]]
    current_plan_currency: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    subscription_status: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    subscription_plan: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    subscription_interval: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    subscription_cancel_at_period_end: Mapped[bool] = mapped_column(default=False, server_default=text("false"))
    access_expires_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    deleted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    deleted_by_user: Mapped[bool] = mapped_column(default=False, server_default=text("false"))
    deletion_reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    deletion_plan: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    alerts_enabled: Mapped[bool] = mapped_column(default=True, server_default=text("true"))
    email_notifications_enabled: Mapped[bool] = mapped_column(default=True, server_default=text("true"))
    top_stock_ideas_frequency: Mapped[str] = mapped_column(Text, default="off", server_default="off", nullable=False)
    watchlist_activity_notifications: Mapped[bool] = mapped_column(default=True, server_default=text("true"))
    signals_notifications: Mapped[bool] = mapped_column(default=True, server_default=text("true"))
    last_seen_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class AppSetting(Base):
    __tablename__ = "app_settings"

    key: Mapped[str] = mapped_column(Text, primary_key=True)
    value: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class FeatureGate(Base):
    __tablename__ = "feature_gates"

    feature_key: Mapped[str] = mapped_column(Text, primary_key=True)
    required_tier: Mapped[str] = mapped_column(Text, default="premium", server_default="premium")
    description: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class PlanLimit(Base):
    __tablename__ = "plan_limits"

    tier: Mapped[str] = mapped_column(Text, primary_key=True)
    feature_key: Mapped[str] = mapped_column(Text, primary_key=True)
    limit_value: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class PlanPrice(Base):
    __tablename__ = "plan_prices"

    tier: Mapped[str] = mapped_column(Text, primary_key=True)
    billing_interval: Mapped[str] = mapped_column(Text, primary_key=True)
    amount_cents: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    currency: Mapped[str] = mapped_column(Text, default="USD", server_default="USD")
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class StripeWebhookEvent(Base):
    __tablename__ = "stripe_webhook_events"

    event_id: Mapped[str] = mapped_column(Text, primary_key=True)
    event_type: Mapped[str] = mapped_column(Text)
    payload_json: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(Text, default="processed", server_default="processed")
    error_message: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    processed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )


class AdminBillingOverrideAuditLog(Base):
    __tablename__ = "admin_billing_override_audit_log"
    __table_args__ = (
        Index("ix_admin_billing_override_target_created", "target_user_id", "created_at"),
        Index("ix_admin_billing_override_admin_created", "admin_user_id", "created_at"),
        Index("ix_admin_billing_override_status_created", "stripe_sync_status", "created_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    admin_user_id: Mapped[Optional[int]]
    admin_email: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    target_user_id: Mapped[int]
    target_email: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    override_type: Mapped[str] = mapped_column(Text)
    previous_state_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}")
    requested_state_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}")
    stripe_customer_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    stripe_subscription_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    stripe_sync_status: Mapped[str] = mapped_column(Text, default="pending", server_default="pending")
    error_message: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )


class EmailTemplate(Base):
    __tablename__ = "email_templates"
    __table_args__ = (
        Index("ix_email_templates_template_key", "template_key", unique=True),
        Index("ix_email_templates_category", "category"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    template_key: Mapped[str] = mapped_column(Text, nullable=False)
    name: Mapped[str] = mapped_column(Text, nullable=False)
    category: Mapped[str] = mapped_column(Text, nullable=False)
    from_name: Mapped[str] = mapped_column(Text, nullable=False)
    from_email: Mapped[str] = mapped_column(Text, nullable=False)
    reply_to: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    subject: Mapped[str] = mapped_column(Text, nullable=False)
    preheader: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    body_text: Mapped[str] = mapped_column(Text, nullable=False)
    body_html: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    variables_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]")
    enabled: Mapped[bool] = mapped_column(default=True, server_default=text("true"))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class WatchlistResearchLink(Base):
    """Each original alert owns one durable claim, including secondary links in a grouped message."""
    __tablename__ = "watchlist_research_links"

    id: Mapped[int] = mapped_column(primary_key=True)
    delivery_id: Mapped[int] = mapped_column(ForeignKey("email_deliveries.id", ondelete="CASCADE"), index=True)
    member_hash: Mapped[str] = mapped_column(Text, unique=True)
    token_hash: Mapped[str] = mapped_column(Text, unique=True)
    symbol: Mapped[str] = mapped_column(Text)
    clicked_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    click_checked_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    landed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    returned_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    researched_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    panel: Mapped[Optional[str]] = mapped_column(Text)


class EmailDelivery(Base):
    __tablename__ = "email_deliveries"
    __table_args__ = (
        Index("ix_email_deliveries_user_created", "user_id", "created_at"),
        Index("ix_email_deliveries_status", "status"),
        Index("ix_email_deliveries_template_key", "template_key"),
        Index("ix_email_deliveries_idempotency_key", "idempotency_key", unique=True),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    user_id: Mapped[Optional[int]]
    to_email: Mapped[str] = mapped_column(Text, nullable=False)
    from_email: Mapped[str] = mapped_column(Text, nullable=False)
    template_key: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    category: Mapped[str] = mapped_column(Text, nullable=False)
    subject: Mapped[str] = mapped_column(Text, nullable=False)
    provider: Mapped[str] = mapped_column(Text, nullable=False)
    provider_message_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    status: Mapped[str] = mapped_column(Text, default="queued", server_default="queued")
    idempotency_key: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    payload_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )
    sent_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)


class AiMarketingCampaign(Base):
    __tablename__ = "ai_marketing_campaigns"
    __table_args__ = (
        Index("ix_ai_marketing_campaigns_enabled", "enabled"),
        Index("ix_ai_marketing_campaigns_mode", "mode"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(Text, nullable=False)
    enabled: Mapped[bool] = mapped_column(default=True, server_default=text("true"), nullable=False)
    mode: Mapped[str] = mapped_column(Text, nullable=False)
    campaign_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    content_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    status: Mapped[str] = mapped_column(Text, default="active", server_default="active", nullable=False)
    schedule_config_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    weekdays_only: Mapped[bool] = mapped_column(default=True, server_default=text("true"), nullable=False)
    run_time: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    timezone: Mapped[str] = mapped_column(Text, default="America/Los_Angeles", server_default="America/Los_Angeles", nullable=False)
    recipient_email: Mapped[str] = mapped_column(Text, default="jarod@walnutmarkets.com", server_default="jarod@walnutmarkets.com", nullable=False)
    source_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_reference_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    filters_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    output_preferences_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    created_by: Mapped[Optional[int]]
    updated_by: Mapped[Optional[int]]
    last_run_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    next_run_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    platforms_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    keywords_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    tickers_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    subreddits_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    query_templates_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    minimum_relevance_score: Mapped[int] = mapped_column(default=60, server_default=text("60"), nullable=False)
    max_items_per_run: Mapped[int] = mapped_column(default=10, server_default=text("10"), nullable=False)
    max_drafts_per_day: Mapped[int] = mapped_column(default=1, server_default=text("1"), nullable=False)
    recency: Mapped[str] = mapped_column(Text, default="week", server_default="week", nullable=False)
    default_destination_page: Mapped[str] = mapped_column(Text, default="https://walnutmarkets.com", server_default="https://walnutmarkets.com", nullable=False)
    include_disclosure: Mapped[bool] = mapped_column(default=True, server_default=text("true"), nullable=False)
    scheduled_digest_enabled: Mapped[bool] = mapped_column(default=False, server_default=text("false"), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class AiMarketingCampaignRun(Base):
    __tablename__ = "ai_marketing_campaign_runs"
    __table_args__ = (
        Index("ix_ai_marketing_campaign_runs_campaign_time", "campaign_id", "run_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    campaign_id: Mapped[int] = mapped_column(nullable=False)
    campaign_type: Mapped[str] = mapped_column(Text, nullable=False)
    run_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    candidates_considered: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    drafts_generated: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    emails_sent: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    failure_reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    payload_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)


class AiMarketingSetting(Base):
    __tablename__ = "ai_marketing_settings"

    key: Mapped[str] = mapped_column(Text, primary_key=True)
    value: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    is_secret: Mapped[bool] = mapped_column(default=False, server_default=text("false"), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class AiMarketingArticleCandidate(Base):
    __tablename__ = "ai_marketing_article_candidates"
    __table_args__ = (
        Index("ix_ai_marketing_article_candidates_provider_hash", "provider", "dedupe_hash", unique=True),
        Index("ix_ai_marketing_article_candidates_published", "published_at"),
        Index("ix_ai_marketing_article_candidates_seen", "last_seen_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    provider: Mapped[str] = mapped_column(Text, default="fmp", server_default="fmp", nullable=False)
    provider_article_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    title: Mapped[str] = mapped_column(Text, nullable=False)
    url: Mapped[str] = mapped_column(Text, nullable=False)
    site: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    published_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    tickers_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    image_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    summary: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    raw_metadata_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    dedupe_hash: Mapped[str] = mapped_column(Text, nullable=False)


class AiMarketingOpportunity(Base):
    __tablename__ = "ai_marketing_opportunities"
    __table_args__ = (
        UniqueConstraint("platform", "source_dedupe_key", name="uq_ai_marketing_opportunities_source"),
        Index("ix_ai_marketing_opportunities_campaign_status", "campaign_id", "status"),
        Index("ix_ai_marketing_opportunities_status_created", "status", "created_at"),
        Index("ix_ai_marketing_opportunities_platform_created", "platform", "created_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    campaign_id: Mapped[Optional[int]]
    platform: Mapped[str] = mapped_column(Text, nullable=False)
    source_provider: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_url: Mapped[str] = mapped_column(Text, nullable=False)
    source_dedupe_key: Mapped[str] = mapped_column(Text, nullable=False)
    title: Mapped[str] = mapped_column(Text, nullable=False)
    excerpt: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    author: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    community: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_score: Mapped[Optional[int]]
    comment_count: Mapped[Optional[int]]
    source_created_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    status: Mapped[str] = mapped_column(Text, default="new", server_default="new", nullable=False)
    campaign_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    content_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_platform: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    ticker_theme: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    recommended_action: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    matched_keywords_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    matched_tickers_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    fit_score: Mapped[Optional[int]]
    relevance_score: Mapped[Optional[int]]
    spam_risk_score: Mapped[Optional[int]]
    intent: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    suggested_destination_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    short_reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    compliance_notes: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    generated_content: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    full_markdown: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    alternate_versions_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    quality_scores_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    source_notes_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    missing_data_notes_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    asset_refs_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    raw_metadata_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )
    last_seen_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    emailed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    opened_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    copied_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    posted_manually_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)


class AiMarketingSuggestion(Base):
    __tablename__ = "ai_marketing_suggestions"
    __table_args__ = (
        Index("ix_ai_marketing_suggestions_opportunity_created", "opportunity_id", "created_at"),
        Index("ix_ai_marketing_suggestions_campaign_created", "campaign_id", "created_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    opportunity_id: Mapped[int]
    campaign_id: Mapped[Optional[int]]
    model: Mapped[str] = mapped_column(Text, nullable=False)
    relevance_score: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    spam_risk_score: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    detected_tickers_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    intent: Mapped[str] = mapped_column(Text, default="other", server_default="other", nullable=False)
    campaign_type: Mapped[str] = mapped_column(Text, default="legacy_outreach_campaign", server_default="legacy_outreach_campaign", nullable=False)
    content_type: Mapped[str] = mapped_column(Text, default="reddit_reply", server_default="reddit_reply", nullable=False)
    platform: Mapped[str] = mapped_column(Text, default="reddit", server_default="reddit", nullable=False)
    audience: Mapped[str] = mapped_column(Text, default="", server_default="", nullable=False)
    recommended_action: Mapped[str] = mapped_column(Text, default="reply", server_default="reply", nullable=False)
    reply_angle: Mapped[str] = mapped_column(Text, default="other", server_default="other", nullable=False)
    content_angle: Mapped[str] = mapped_column(Text, default="", server_default="", nullable=False)
    value_added_insight: Mapped[str] = mapped_column(Text, default="", server_default="", nullable=False)
    walnut_feature_to_mention: Mapped[str] = mapped_column(Text, default="", server_default="", nullable=False)
    suggested_destination_url: Mapped[str] = mapped_column(Text, nullable=False)
    suggested_reply: Mapped[str] = mapped_column(Text, nullable=False)
    suggested_post: Mapped[str] = mapped_column(Text, default="", server_default="", nullable=False)
    suggested_ad_variants_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    influencer_outreach_draft: Mapped[str] = mapped_column(Text, default="", server_default="", nullable=False)
    report_pack_outline: Mapped[str] = mapped_column(Text, default="", server_default="", nullable=False)
    alternate_hooks_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    title_options_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    disclosure_text: Mapped[str] = mapped_column(Text, default="", server_default="", nullable=False)
    assets_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    alternate_reply_more_direct: Mapped[str] = mapped_column(Text, default="", server_default="", nullable=False)
    short_reason: Mapped[str] = mapped_column(Text, nullable=False)
    compliance_notes: Mapped[str] = mapped_column(Text, nullable=False)
    prompt_version: Mapped[str] = mapped_column(Text, default="ai_marketing_v2", server_default="ai_marketing_v2", nullable=False)
    raw_response_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class AiMarketingEmailLog(Base):
    __tablename__ = "ai_marketing_email_logs"
    __table_args__ = (
        Index("ix_ai_marketing_email_logs_created", "created_at"),
        Index("ix_ai_marketing_email_logs_status", "status"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    delivery_id: Mapped[Optional[int]]
    to_email: Mapped[str] = mapped_column(Text, nullable=False)
    subject: Mapped[str] = mapped_column(Text, nullable=False)
    opportunity_ids_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    status: Mapped[str] = mapped_column(Text, default="queued", server_default="queued", nullable=False)
    payload_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    sent_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)


class AiGrowthEmailActionToken(Base):
    __tablename__ = "ai_growth_email_action_tokens"
    __table_args__ = (
        Index("ix_ai_growth_email_action_tokens_token", "token_id", unique=True),
        Index("ix_ai_growth_email_action_tokens_draft", "draft_id"),
        Index("ix_ai_growth_email_action_tokens_created", "created_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    token_id: Mapped[str] = mapped_column(Text, nullable=False)
    draft_id: Mapped[int] = mapped_column(nullable=False)
    action: Mapped[str] = mapped_column(Text, nullable=False)
    actor_email: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    nonce_hash: Mapped[str] = mapped_column(Text, nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    used_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    result: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    ip_address: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    user_agent: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class RedditAdDraft(Base):
    __tablename__ = "reddit_ad_drafts"
    __table_args__ = (
        Index("ix_reddit_ad_drafts_status_created", "status", "created_at"),
        Index("ix_reddit_ad_drafts_approver", "approved_by", "approved_at"),
        Index("ix_reddit_ad_drafts_token_hash", "extension_token_hash"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    status: Mapped[str] = mapped_column(Text, default="draft", server_default="draft", nullable=False)
    campaign_objective: Mapped[str] = mapped_column(Text, nullable=False)
    audience: Mapped[str] = mapped_column(Text, nullable=False)
    geography: Mapped[str] = mapped_column(Text, nullable=False)
    product_angle: Mapped[str] = mapped_column(Text, nullable=False)
    plan: Mapped[str] = mapped_column(Text, nullable=False)
    tone: Mapped[str] = mapped_column(Text, nullable=False)
    destination_type: Mapped[str] = mapped_column(Text, nullable=False)
    destination_url: Mapped[str] = mapped_column(Text, nullable=False)
    ticker_symbols_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    research_urls_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    input_settings_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    generated_draft_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    final_draft_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    compliance_warnings_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    creative_reference_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    created_by: Mapped[Optional[int]]
    updated_by: Mapped[Optional[int]]
    approved_by: Mapped[Optional[int]]
    approver_email: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    approved_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    archived_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    extension_token_hash: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    extension_token_expires_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    raw_openai_response_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    audit_log_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class BillingTransaction(Base):
    __tablename__ = "billing_transactions"
    __table_args__ = (
        Index("ix_billing_transactions_user_charged", "user_id", "charged_at"),
        Index("ix_billing_transactions_customer", "stripe_customer_id"),
        Index("ix_billing_transactions_subscription", "stripe_subscription_id"),
        Index("ix_billing_transactions_invoice", "stripe_invoice_id", unique=True),
        Index("ix_billing_transactions_charged_at", "charged_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    stripe_customer_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    stripe_subscription_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    stripe_invoice_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    stripe_payment_intent_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    stripe_charge_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    user_id: Mapped[Optional[int]]
    customer_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    customer_email: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    billing_country: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    billing_state_province: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    billing_postal_code: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    description: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    billing_period_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    service_period_start: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    service_period_end: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    subtotal_amount: Mapped[Optional[int]]
    tax_amount: Mapped[Optional[int]]
    total_amount: Mapped[Optional[int]]
    currency: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    charged_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    payment_status: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    access_expires_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    refund_status: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    tax_breakdown_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    payload_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class PageViewEvent(Base):
    __tablename__ = "page_view_events"
    __table_args__ = (
        Index("ix_page_view_events_created_at", "created_at"),
        Index("ix_page_view_events_normalized_created", "normalized_path", "created_at"),
        Index("ix_page_view_events_user_created", "user_id", "created_at"),
        Index("ix_page_view_events_session_created", "session_id_hash", "created_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    user_id: Mapped[Optional[int]]
    session_id_hash: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    path: Mapped[str] = mapped_column(Text)
    normalized_path: Mapped[str] = mapped_column(Text)
    route_group: Mapped[str] = mapped_column(Text)
    referrer_path: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    user_agent_family: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    device_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    is_authenticated: Mapped[bool] = mapped_column(default=False, server_default=text("false"))
    plan_at_time: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    metadata_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )


class NotificationSubscription(Base):
    __tablename__ = "notification_subscriptions"
    __table_args__ = (
        Index("ix_notification_subscriptions_source", "source_type", "source_id"),
        Index("ix_notification_subscriptions_active_frequency", "active", "frequency"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    email: Mapped[str] = mapped_column(Text)
    source_type: Mapped[str] = mapped_column(Text)
    source_id: Mapped[str] = mapped_column(Text)
    source_name: Mapped[str] = mapped_column(Text)
    source_payload_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    frequency: Mapped[str] = mapped_column(Text, default="daily", server_default="daily")
    only_if_new: Mapped[bool] = mapped_column(default=True, server_default=text("true"))
    active: Mapped[bool] = mapped_column(default=True, server_default=text("true"))
    alert_triggers_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]")
    min_smart_score: Mapped[Optional[int]]
    large_trade_amount: Mapped[Optional[int]]
    last_delivered_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class GovernmentContract(Base):
    __tablename__ = "government_contracts"
    __table_args__ = (
        Index("ix_government_contracts_symbol", "symbol"),
        Index("ix_government_contracts_symbol_award_date", "symbol", "award_date"),
        Index("ix_government_contracts_award_date", "award_date"),
        Index("ix_government_contracts_award_amount", "award_amount"),
        Index("ix_government_contracts_awarding_agency", "awarding_agency"),
        Index("ix_government_contracts_source_award_id", "source", "award_id", unique=True),
        Index("ix_government_contracts_source_dedupe_key", "source", "dedupe_key", unique=True),
        Index("ix_government_contracts_event_id", "event_id", unique=True),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    event_id: Mapped[Optional[int]]
    award_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    dedupe_key: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    symbol: Mapped[str] = mapped_column(Text)
    recipient_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    raw_recipient_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    award_date: Mapped[dt.date]
    award_amount: Mapped[float]
    awarding_agency: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    awarding_sub_agency: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    funding_agency: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    funding_sub_agency: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    period_start: Mapped[Optional[dt.date]]
    period_end: Mapped[Optional[dt.date]]
    description: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    contract_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source: Mapped[str] = mapped_column(Text, default="usaspending", server_default="usaspending")
    mapping_method: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    mapping_confidence: Mapped[Optional[float]]
    payload_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class GovernmentContractAction(Base):
    __tablename__ = "government_contract_actions"
    __table_args__ = (
        Index("ix_government_contract_actions_symbol", "symbol"),
        Index("ix_government_contract_actions_action_date", "action_date"),
        Index("ix_government_contract_actions_obligated_amount", "obligated_amount"),
        Index("ix_government_contract_actions_parent_award_id", "parent_award_id"),
        Index("ix_government_contract_actions_event_id", "event_id", unique=True),
        UniqueConstraint(
            "source",
            "parent_award_id",
            "modification_number",
            name="uq_government_contract_actions_modification",
        ),
        UniqueConstraint(
            "source",
            "parent_award_id",
            "dedupe_key",
            name="uq_government_contract_actions_dedupe",
        ),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    event_id: Mapped[Optional[int]]
    parent_award_id: Mapped[str] = mapped_column(Text)
    modification_number: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    dedupe_key: Mapped[str] = mapped_column(Text)
    symbol: Mapped[str] = mapped_column(Text)
    recipient_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    company_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    awarding_agency: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    awarding_sub_agency: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    action_date: Mapped[dt.date]
    obligated_amount: Mapped[float]
    description: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    action_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source: Mapped[str] = mapped_column(Text, default="usaspending", server_default="usaspending")
    payload_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class SavedScreen(Base):
    __tablename__ = "saved_screens"
    __table_args__ = (
        Index("ix_saved_screens_user_updated", "user_id", "updated_at"),
        Index("ix_saved_screens_user_refreshed", "user_id", "last_refreshed_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    user_id: Mapped[int]
    name: Mapped[str] = mapped_column(Text)
    params_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}")
    last_viewed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    last_refreshed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class SavedScreenSnapshot(Base):
    __tablename__ = "saved_screen_snapshots"
    __table_args__ = (
        Index("ix_saved_screen_snapshots_screen_observed", "saved_screen_id", "observed_at"),
        Index("ix_saved_screen_snapshots_scope", "user_id", "saved_screen_id", "ticker", unique=True),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    user_id: Mapped[int]
    saved_screen_id: Mapped[int]
    ticker: Mapped[str] = mapped_column(Text)
    confirmation_score: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    confirmation_band: Mapped[str] = mapped_column(Text, default="inactive", server_default="inactive")
    direction: Mapped[str] = mapped_column(Text, default="neutral", server_default="neutral")
    source_count: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    why_now_state: Mapped[str] = mapped_column(Text, default="inactive", server_default="inactive")
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class SavedScreenEvent(Base):
    __tablename__ = "saved_screen_events"
    __table_args__ = (
        Index("ix_saved_screen_events_user_created", "user_id", "created_at"),
        Index("ix_saved_screen_events_screen_created", "saved_screen_id", "created_at"),
        Index("ix_saved_screen_events_dedupe", "user_id", "saved_screen_id", "ticker", "event_type", "created_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    user_id: Mapped[int]
    saved_screen_id: Mapped[int]
    ticker: Mapped[str] = mapped_column(Text)
    event_type: Mapped[str] = mapped_column(Text)
    title: Mapped[str] = mapped_column(Text)
    description: Mapped[str] = mapped_column(Text)
    before_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    after_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )


class MonitoringAlert(Base):
    __tablename__ = "monitoring_alerts"
    __table_args__ = (
        UniqueConstraint(
            "user_id",
            "source_type",
            "source_id",
            "event_id",
            name="uq_monitoring_alert_source_event",
        ),
        Index("ix_monitoring_alerts_user_read", "user_id", "read_at", "created_at"),
        Index("ix_monitoring_alerts_source_read", "user_id", "source_type", "source_id", "read_at"),
        Index("ix_monitoring_alerts_user_dismissed", "user_id", "dismissed_at", "created_at"),
        Index("ix_monitoring_alerts_event_created", "event_created_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    user_id: Mapped[int]
    source_type: Mapped[str] = mapped_column(Text)
    source_id: Mapped[str] = mapped_column(Text)
    source_name: Mapped[str] = mapped_column(Text)
    event_id: Mapped[int]
    alert_type: Mapped[str] = mapped_column(Text)
    symbol: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    title: Mapped[str] = mapped_column(Text)
    body: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    payload_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}")
    event_created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )
    read_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    dismissed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)


class NotificationDelivery(Base):
    __tablename__ = "notification_deliveries"
    __table_args__ = (
        Index("ix_notification_deliveries_subscription_created", "subscription_id", "created_at"),
        Index("ix_notification_deliveries_status", "status"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    subscription_id: Mapped[int]
    channel: Mapped[str] = mapped_column(Text, default="email", server_default="email")
    status: Mapped[str] = mapped_column(Text)
    subject: Mapped[str] = mapped_column(Text)
    body_text: Mapped[str] = mapped_column(Text)
    items_count: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    alerts_count: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )
    delivered_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)


class Event(Base):
    __tablename__ = "events"
    __table_args__ = (
        Index("ix_events_event_type_ts", "event_type", "ts"),
        Index("ix_events_ts", "ts"),
        Index("ix_events_symbol", "symbol"),
        Index("ix_events_member_bioguide_id", "member_bioguide_id"),
        Index("ix_events_party", "party"),
        Index("ix_events_chamber", "chamber"),
        Index("ix_events_trade_type", "trade_type"),
        Index("ix_events_event_date", "event_date"),
        Index("ix_events_symbol_event_date", "symbol", "event_date"),
        Index("ix_events_symbol_ts", "symbol", "ts"),
        Index("ix_events_source_filing_id", "source_filing_id"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    event_type: Mapped[str]
    ts: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    event_date: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    symbol: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source: Mapped[str]
    impact_score: Mapped[float] = mapped_column(
        default=0.0,
        server_default=text("0.0"),
    )
    payload_json: Mapped[str] = mapped_column(Text)
    member_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    member_bioguide_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    chamber: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    party: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    trade_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    transaction_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    amount_min: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    amount_max: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    data_source: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_provider: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_filing_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_document_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    parser_version: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    provider_priority: Mapped[Optional[int]] = mapped_column(nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )


class QuoteCache(Base):
    __tablename__ = "quotes_cache"

    symbol: Mapped[str] = mapped_column(Text, primary_key=True)
    price: Mapped[float]
    asof_ts: Mapped[datetime] = mapped_column(DateTime(timezone=False))
    market_cap: Mapped[Optional[float]] = mapped_column(nullable=True)
    quote_metadata_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)


class PriceCache(Base):
    __tablename__ = "price_cache"

    symbol: Mapped[str] = mapped_column(Text, primary_key=True)
    date: Mapped[str] = mapped_column(Text, primary_key=True)
    close: Mapped[float]
    adjusted_close: Mapped[Optional[float]] = mapped_column(nullable=True)
    raw_close: Mapped[Optional[float]] = mapped_column(nullable=True)
    open_price: Mapped[Optional[float]] = mapped_column(nullable=True)
    high_price: Mapped[Optional[float]] = mapped_column(nullable=True)
    low_price: Mapped[Optional[float]] = mapped_column(nullable=True)
    volume: Mapped[Optional[float]] = mapped_column(nullable=True)
    day_volume: Mapped[Optional[float]] = mapped_column(nullable=True)
    dollar_volume: Mapped[Optional[float]] = mapped_column(nullable=True)
    split_coefficient: Mapped[Optional[float]] = mapped_column(nullable=True)
    dividend_amount: Mapped[Optional[float]] = mapped_column(nullable=True)
    price_source: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    provider_symbol: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    adjustment_status: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class SeoEntitySnapshot(Base):
    __tablename__ = "seo_entity_snapshots"
    __table_args__ = (
        UniqueConstraint("entity_type", "entity_key", name="uq_seo_entity_snapshots_type_key"),
        Index("ix_seo_entity_snapshots_canonical_path", "canonical_path"),
        Index("ix_seo_entity_snapshots_indexable", "entity_type", "indexable", "updated_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    entity_type: Mapped[str] = mapped_column(Text, nullable=False)
    entity_key: Mapped[str] = mapped_column(Text, nullable=False)
    canonical_path: Mapped[str] = mapped_column(Text, nullable=False)
    title: Mapped[str] = mapped_column(Text, nullable=False)
    meta_description: Mapped[str] = mapped_column(Text, nullable=False)
    indexable: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"), nullable=False)
    payload_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    content_hash: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    schema_version: Mapped[int] = mapped_column(default=1, server_default=text("1"), nullable=False)
    data_as_of: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    generated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class MarketPressureSnapshot(Base):
    __tablename__ = "market_pressure_snapshots"
    __table_args__ = (
        UniqueConstraint("universe", "period", "symbol", name="uq_market_pressure_snapshot_universe_period_symbol"),
        Index("ix_market_pressure_snapshots_universe_period", "universe", "period", "generated_at"),
        Index("ix_market_pressure_snapshots_symbol", "symbol"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    universe: Mapped[str] = mapped_column(Text, nullable=False)
    period: Mapped[str] = mapped_column(Text, nullable=False, default="1d", server_default="1d")
    symbol: Mapped[str] = mapped_column(Text, nullable=False)
    company_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    sector: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    exchange: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    price_change_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    market_cap: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    confirmation_score: Mapped[Optional[int]] = mapped_column(nullable=True)
    confirmation_direction: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    data_state: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    price_as_of: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    confirmation_as_of: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    generated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    source: Mapped[str] = mapped_column(Text, default="market_pressure_ingest", server_default="market_pressure_ingest", nullable=False)
    tile_json: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class LeaderboardSnapshot(Base):
    """One persisted payload per named leaderboard, refreshed by background jobs."""

    __tablename__ = "leaderboard_snapshots"

    id: Mapped[int] = mapped_column(primary_key=True)
    leaderboard_key: Mapped[str] = mapped_column(Text, unique=True, index=True)
    generated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    payload_json: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class ConfirmationMethodologyVersion(Base):
    __tablename__ = "confirmation_methodology_versions"
    __table_args__ = (
        UniqueConstraint("version", name="uq_confirmation_methodology_versions_version"),
        Index(
            "uq_confirmation_methodology_versions_current",
            "is_current",
            unique=True,
            sqlite_where=text("is_current = 1"),
            postgresql_where=text("is_current"),
        ),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    version: Mapped[str] = mapped_column(Text, nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False)
    configuration_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    code_commit_sha: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    deployed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    retired_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    is_current: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class ConfirmationScoreSnapshot(Base):
    __tablename__ = "confirmation_score_snapshots"
    __table_args__ = (
        UniqueConstraint(
            "security_id",
            "methodology_version_id",
            "market_date",
            "input_hash",
            "calculation_type",
            name="uq_confirmation_score_snapshots_live_input",
        ),
        Index("ix_confirmation_score_snapshots_security_calculated", "security_id", "calculated_at"),
        Index("ix_confirmation_score_snapshots_market_date", "market_date"),
        Index("ix_confirmation_score_snapshots_methodology", "methodology_version_id"),
        Index("ix_confirmation_score_snapshots_type", "calculation_type"),
        Index("ix_confirmation_score_snapshots_input_hash", "input_hash"),
        Index("ix_confirmation_score_snapshots_created", "created_at"),
        Index("ix_confirmation_score_snapshots_ticker", "ticker_at_time"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    security_id: Mapped[int] = mapped_column(nullable=False)
    ticker_at_time: Mapped[str] = mapped_column(Text, nullable=False)
    calculated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    market_date: Mapped[dt.date] = mapped_column(nullable=False)
    score: Mapped[int] = mapped_column(nullable=False)
    direction: Mapped[str] = mapped_column(Text, nullable=False)
    strength: Mapped[str] = mapped_column(Text, nullable=False)
    reference_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    reference_price_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    reference_price_source: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    active_source_count: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    active_sources_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    source_contributions_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    source_freshness_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    input_hash: Mapped[str] = mapped_column(Text, nullable=False)
    methodology_version_id: Mapped[int] = mapped_column(nullable=False)
    calculation_type: Mapped[str] = mapped_column(Text, default="live", server_default="live", nullable=False)
    code_commit_sha: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    supersedes_snapshot_id: Mapped[Optional[int]] = mapped_column(nullable=True)
    correction_reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class OutcomeEntry(Base):
    """Executable point-in-time entry for an immutable Confirmation snapshot."""

    __tablename__ = "outcome_entries"
    __table_args__ = (
        UniqueConstraint("snapshot_id", name="uq_outcome_entries_snapshot"),
        UniqueConstraint("entry_key", name="uq_outcome_entries_entry_key"),
        CheckConstraint("entry_price > 0", name="ck_outcome_entries_price_positive"),
        CheckConstraint("benchmark_entry_price > 0", name="ck_outcome_entries_benchmark_price_positive"),
        CheckConstraint("entry_price_type = 'official_open'", name="ck_outcome_entries_price_type"),
        CheckConstraint("entry_price_at >= qualifying_event_at", name="ck_outcome_entries_no_lookahead"),
        CheckConstraint("benchmark_entry_price_at = entry_price_at", name="ck_outcome_entries_benchmark_aligned"),
        Index("ix_outcome_entries_security_session", "security_id", "entry_session_date"),
        Index("ix_outcome_entries_qualifying_event", "qualifying_event_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    snapshot_id: Mapped[int] = mapped_column(nullable=False)
    security_id: Mapped[int] = mapped_column(nullable=False)
    ticker_at_time: Mapped[str] = mapped_column(Text, nullable=False)
    entry_key: Mapped[str] = mapped_column(Text, nullable=False)
    qualifying_event_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    evidence_cutoff_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    entry_session_date: Mapped[dt.date] = mapped_column(nullable=False)
    entry_price: Mapped[float] = mapped_column(Float, nullable=False)
    entry_price_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    entry_price_type: Mapped[str] = mapped_column(Text, default="official_open", server_default="official_open", nullable=False)
    entry_price_source: Mapped[str] = mapped_column(Text, nullable=False)
    adjustment_type: Mapped[str] = mapped_column(Text, nullable=False)
    benchmark_symbol: Mapped[str] = mapped_column(Text, default="SPY", server_default="SPY", nullable=False)
    benchmark_entry_price: Mapped[float] = mapped_column(Float, nullable=False)
    benchmark_entry_price_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    benchmark_price_source: Mapped[str] = mapped_column(Text, nullable=False)
    methodology_version: Mapped[str] = mapped_column(Text, nullable=False)
    audit_version: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class OutcomeHorizonObservation(Base):
    """Persisted close and returns for one canonical entry/horizon pair."""

    __tablename__ = "outcome_horizon_observations"
    __table_args__ = (
        UniqueConstraint("entry_id", "horizon_days", name="uq_outcome_horizon_entry_days"),
        CheckConstraint("horizon_days IN (7,30,90,180,365)", name="ck_outcome_horizon_days"),
        CheckConstraint("security_price > 0", name="ck_outcome_horizon_security_price_positive"),
        CheckConstraint("benchmark_price > 0", name="ck_outcome_horizon_benchmark_price_positive"),
        CheckConstraint("price_type = 'official_close'", name="ck_outcome_horizon_price_type"),
        CheckConstraint("benchmark_session_date = security_session_date", name="ck_outcome_horizon_benchmark_aligned"),
        CheckConstraint("benchmark_price_at = security_price_at", name="ck_outcome_horizon_timestamp_aligned"),
        Index("ix_outcome_horizon_target", "target_date", "horizon_days"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    entry_id: Mapped[int] = mapped_column(nullable=False)
    snapshot_id: Mapped[int] = mapped_column(nullable=False)
    horizon_days: Mapped[int] = mapped_column(nullable=False)
    target_date: Mapped[dt.date] = mapped_column(nullable=False)
    security_price: Mapped[float] = mapped_column(Float, nullable=False)
    security_price_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    security_session_date: Mapped[dt.date] = mapped_column(nullable=False)
    security_price_source: Mapped[str] = mapped_column(Text, nullable=False)
    benchmark_price: Mapped[float] = mapped_column(Float, nullable=False)
    benchmark_price_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    benchmark_session_date: Mapped[dt.date] = mapped_column(nullable=False)
    benchmark_price_source: Mapped[str] = mapped_column(Text, nullable=False)
    price_type: Mapped[str] = mapped_column(Text, default="official_close", server_default="official_close", nullable=False)
    adjustment_type: Mapped[str] = mapped_column(Text, nullable=False)
    security_return_pct: Mapped[float] = mapped_column(Float, nullable=False)
    benchmark_return_pct: Mapped[float] = mapped_column(Float, nullable=False)
    excess_return_pct: Mapped[float] = mapped_column(Float, nullable=False)
    audit_version: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class OutcomeEvidenceProvenance(Base):
    """Evidence identifiers and public-availability timestamps used by a score."""

    __tablename__ = "outcome_evidence_provenance"
    __table_args__ = (
        UniqueConstraint("snapshot_id", "source_key", "evidence_id", name="uq_outcome_evidence_snapshot_source_id"),
        CheckConstraint("available_at <= qualifying_event_at", name="ck_outcome_evidence_no_lookahead"),
        Index("ix_outcome_evidence_snapshot", "snapshot_id", "source_key"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    snapshot_id: Mapped[int] = mapped_column(nullable=False)
    source_key: Mapped[str] = mapped_column(Text, nullable=False)
    evidence_id: Mapped[str] = mapped_column(Text, nullable=False)
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    qualifying_event_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    source_timestamp: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    source_payload_hash: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class OutcomeCorrectionAudit(Base):
    __tablename__ = "outcome_correction_audit"
    __table_args__ = (Index("ix_outcome_correction_snapshot_created", "snapshot_id", "correction_timestamp"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    snapshot_id: Mapped[int] = mapped_column(nullable=False)
    record_type: Mapped[str] = mapped_column(Text, nullable=False)
    record_id: Mapped[Optional[int]] = mapped_column(nullable=True)
    field_name: Mapped[str] = mapped_column(Text, nullable=False)
    previous_value: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    corrected_value: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    correction_reason: Mapped[str] = mapped_column(Text, nullable=False)
    audit_version: Mapped[str] = mapped_column(Text, nullable=False)
    correction_timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


def _prevent_snapshot_mutation(_mapper, _connection, target: ConfirmationScoreSnapshot) -> None:
    raise ValueError("confirmation score snapshots are immutable")


def _prevent_used_methodology_mutation(_mapper, connection, target: ConfirmationMethodologyVersion) -> None:
    state = inspect(target)
    immutable_fields = {
        "version",
        "description",
        "configuration_json",
        "code_commit_sha",
        "deployed_at",
    }
    if not any(state.attrs[name].history.has_changes() for name in immutable_fields):
        return
    count = connection.execute(
        text("SELECT COUNT(1) FROM confirmation_score_snapshots WHERE methodology_version_id = :id"),
        {"id": target.id},
    ).scalar()
    if count:
        raise ValueError("used confirmation methodology versions are immutable")


event.listen(ConfirmationScoreSnapshot, "before_update", _prevent_snapshot_mutation)
event.listen(ConfirmationScoreSnapshot, "before_delete", _prevent_snapshot_mutation)
event.listen(ConfirmationMethodologyVersion, "before_update", _prevent_used_methodology_mutation)


class TickerMeta(Base):
    __tablename__ = "ticker_meta"

    symbol: Mapped[str] = mapped_column(Text, primary_key=True)
    company_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    exchange: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    sector: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    industry: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    country: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=False),
        default=lambda: datetime.now(timezone.utc).replace(tzinfo=None),
        nullable=False,
    )


class SearchEntity(Base):
    __tablename__ = "search_entities"
    __table_args__ = (
        UniqueConstraint("entity_id", name="uq_search_entities_entity_id"),
        Index("ix_search_entities_type", "entity_type"),
        Index("ix_search_entities_ticker", "ticker"),
        Index("ix_search_entities_normalized", "normalized_search_text"),
        Index("ix_search_entities_compact", "compact_search_text"),
        Index("ix_search_entities_updated", "updated_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    entity_id: Mapped[str] = mapped_column(Text, nullable=False)
    entity_type: Mapped[str] = mapped_column(Text, nullable=False)
    source_table: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    display_name: Mapped[str] = mapped_column(Text, nullable=False)
    canonical_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    ticker: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    company_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    aliases_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    keywords_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    subtitle: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    canonical_url: Mapped[str] = mapped_column(Text, nullable=False)
    popularity_score: Mapped[float] = mapped_column(Float, default=0.0, server_default=text("0"), nullable=False)
    search_text: Mapped[str] = mapped_column(Text, nullable=False)
    normalized_search_text: Mapped[str] = mapped_column(Text, nullable=False)
    compact_search_text: Mapped[str] = mapped_column(Text, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class SearchEntityTerm(Base):
    __tablename__ = "search_entity_terms"
    __table_args__ = (
        UniqueConstraint("entity_id", "term_type", "normalized_term", "compact_term", name="uq_search_entity_terms_entity_term"),
        Index("ix_search_entity_terms_entity_id", "entity_id"),
        Index("ix_search_entity_terms_type", "entity_type"),
        Index("ix_search_entity_terms_term_type", "term_type"),
        Index("ix_search_entity_terms_normalized", "normalized_term"),
        Index("ix_search_entity_terms_compact", "compact_term"),
        Index("ix_search_entity_terms_normalized_entity", "normalized_term", "entity_id"),
        Index("ix_search_entity_terms_compact_entity", "compact_term", "entity_id"),
        Index("ix_search_entity_terms_normalized_rank", "normalized_term", "rank_weight"),
        Index("ix_search_entity_terms_compact_rank", "compact_term", "rank_weight"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    entity_id: Mapped[str] = mapped_column(Text, nullable=False)
    entity_type: Mapped[str] = mapped_column(Text, nullable=False)
    term_type: Mapped[str] = mapped_column(Text, nullable=False)
    term_text: Mapped[str] = mapped_column(Text, nullable=False)
    normalized_term: Mapped[str] = mapped_column(Text, nullable=False)
    compact_term: Mapped[str] = mapped_column(Text, nullable=False)
    rank_weight: Mapped[float] = mapped_column(Float, default=0.0, server_default=text("0"), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class SearchQueryLog(Base):
    __tablename__ = "search_query_logs"
    __table_args__ = (
        Index("ix_search_query_logs_created", "created_at"),
        Index("ix_search_query_logs_normalized_created", "normalized_query", "created_at"),
        Index("ix_search_query_logs_result_count", "result_count"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    query: Mapped[str] = mapped_column(Text, nullable=False)
    normalized_query: Mapped[str] = mapped_column(Text, nullable=False)
    result_count: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    top_result_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    latency_ms: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class FundamentalsCache(Base):
    __tablename__ = "fundamentals_cache"
    __table_args__ = (
        UniqueConstraint("symbol", "provider", name="uq_fundamentals_cache_symbol_provider"),
        Index("ix_fundamentals_cache_symbol", "symbol"),
        Index("ix_fundamentals_cache_provider_fetched", "provider", "fetched_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    symbol: Mapped[str] = mapped_column(Text, nullable=False)
    provider: Mapped[str] = mapped_column(Text, default="fmp", server_default="fmp", nullable=False)
    fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    period_date: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    status: Mapped[str] = mapped_column(Text, default="ok", server_default="ok", nullable=False)
    error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_evidence_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    company_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    sector: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    industry: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    country: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    exchange: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    market_cap: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    volume: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    avg_volume: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    beta: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    dividend_yield: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    trailing_pe: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    forward_pe: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    price_to_sales: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    ev_to_ebitda: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    gross_margin: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    operating_margin: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    operating_margin_expansion: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    net_margin: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    roe: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    roic: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    revenue_growth: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    eps_growth: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    ebitda_growth: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    free_cash_flow: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    fcf_yield: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    fcf_margin: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    fcf_growth: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    debt_to_equity: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    current_ratio: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    net_debt_to_ebitda: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    eps_ttm: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    earnings_yield: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class FundamentalsSnapshot(Base):
    __tablename__ = "fundamentals_snapshots"
    __table_args__ = (
        UniqueConstraint("symbol", "provider", "snapshot_date", name="uq_fundamentals_snapshots_symbol_provider_date"),
        Index("ix_fundamentals_snapshots_symbol_date", "symbol", "snapshot_date"),
        Index("ix_fundamentals_snapshots_provider_observed", "provider", "observed_at"),
        Index("ix_fundamentals_snapshots_period_date", "period_date"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    symbol: Mapped[str] = mapped_column(Text, nullable=False)
    provider: Mapped[str] = mapped_column(Text, default="fmp", server_default="fmp", nullable=False)
    snapshot_date: Mapped[dt.date] = mapped_column(nullable=False)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    source_fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    period_date: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    status: Mapped[str] = mapped_column(Text, default="ok", server_default="ok", nullable=False)
    error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_evidence_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_payload_hash: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_kind: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    availability_basis: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    data_quality_confidence: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    methodology_version: Mapped[str] = mapped_column(
        Text,
        default="fundamentals_snapshot_v1",
        server_default="fundamentals_snapshot_v1",
        nullable=False,
    )
    company_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    sector: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    industry: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    country: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    exchange: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    market_cap: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    volume: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    avg_volume: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    beta: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    dividend_yield: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    trailing_pe: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    forward_pe: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    price_to_sales: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    ev_to_ebitda: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    gross_margin: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    operating_margin: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    operating_margin_expansion: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    net_margin: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    roe: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    roic: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    revenue_growth: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    eps_growth: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    ebitda_growth: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    free_cash_flow: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    fcf_yield: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    fcf_margin: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    fcf_growth: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    debt_to_equity: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    current_ratio: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    net_debt_to_ebitda: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    eps_ttm: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    earnings_yield: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class AnalystConsensusSnapshot(Base):
    __tablename__ = "analyst_consensus_snapshots"
    __table_args__ = (
        UniqueConstraint("symbol", "snapshot_date", name="uq_analyst_consensus_snapshots_symbol_date"),
        Index("ix_analyst_consensus_snapshots_symbol_date", "symbol", "snapshot_date"),
        Index("ix_analyst_consensus_snapshots_source_ingested", "source", "ingested_at"),
        Index("ix_analyst_consensus_snapshots_availability", "availability_status"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    symbol: Mapped[str] = mapped_column(Text, nullable=False)
    provider_symbol: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    snapshot_date: Mapped[dt.date] = mapped_column(nullable=False)
    strong_buy_count: Mapped[Optional[int]] = mapped_column(nullable=True)
    buy_count: Mapped[Optional[int]] = mapped_column(nullable=True)
    hold_count: Mapped[Optional[int]] = mapped_column(nullable=True)
    sell_count: Mapped[Optional[int]] = mapped_column(nullable=True)
    strong_sell_count: Mapped[Optional[int]] = mapped_column(nullable=True)
    total_rating_count: Mapped[Optional[int]] = mapped_column(nullable=True)
    weighted_rating_value: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    recommendation_label: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    price_target_high: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    price_target_low: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    price_target_median: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    price_target_consensus: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    price_target_average: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    price_target_analyst_count: Mapped[Optional[int]] = mapped_column(nullable=True)
    current_price_at_snapshot: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    current_price_source: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    current_price_as_of: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    median_implied_upside_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    consensus_implied_upside_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    target_dispersion_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    availability_status: Mapped[str] = mapped_column(Text, default="unavailable", server_default="unavailable", nullable=False)
    provider_status: Mapped[str] = mapped_column(Text, default="available", server_default="available", nullable=False)
    source: Mapped[str] = mapped_column(Text, default="fmp", server_default="fmp", nullable=False)
    source_updated_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    provider_error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    methodology_version: Mapped[str] = mapped_column(Text, default="analyst_consensus_v1", server_default="analyst_consensus_v1", nullable=False)
    raw_payload_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    ingested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class AnalystGradeEvent(Base):
    __tablename__ = "analyst_grade_events"
    __table_args__ = (
        UniqueConstraint("source", "event_fingerprint", name="uq_analyst_grade_events_source_fingerprint"),
        Index("ix_analyst_grade_events_symbol_date", "symbol", "published_date"),
        Index("ix_analyst_grade_events_action", "action"),
        Index("ix_analyst_grade_events_provider_id", "provider_event_id"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    symbol: Mapped[str] = mapped_column(Text, nullable=False)
    provider_symbol: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    grading_company: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    analyst_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    previous_grade: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    new_grade: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    action: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    provider_action: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    published_date: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    source_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    provider_event_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    event_fingerprint: Mapped[str] = mapped_column(Text, nullable=False)
    source: Mapped[str] = mapped_column(Text, default="fmp", server_default="fmp", nullable=False)
    raw_payload_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    ingested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class AnalystPriceTargetEvent(Base):
    __tablename__ = "analyst_price_target_events"
    __table_args__ = (
        UniqueConstraint("source", "event_fingerprint", name="uq_analyst_price_target_events_source_fingerprint"),
        Index("ix_analyst_price_target_events_symbol_date", "symbol", "published_date"),
        Index("ix_analyst_price_target_events_provider_id", "provider_event_id"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    symbol: Mapped[str] = mapped_column(Text, nullable=False)
    provider_symbol: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    analyst_company: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    analyst_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    price_target: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    adjusted_price_target: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    price_when_posted: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    published_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    published_date: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    news_title: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    news_publisher: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    news_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    provider_event_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    event_fingerprint: Mapped[str] = mapped_column(Text, nullable=False)
    source: Mapped[str] = mapped_column(Text, default="fmp", server_default="fmp", nullable=False)
    raw_payload_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    ingested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class AnalystConsensusIngestionRun(Base):
    __tablename__ = "analyst_consensus_ingestion_runs"
    __table_args__ = (
        Index("ix_analyst_consensus_runs_job_started", "job_name", "started_at"),
        Index("ix_analyst_consensus_runs_status", "status"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    job_name: Mapped[str] = mapped_column(Text, nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    completed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    status: Mapped[str] = mapped_column(Text, default="running", server_default="running", nullable=False)
    symbols_attempted: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    symbols_succeeded: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    symbols_failed: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    records_inserted: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    records_updated: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    provider_errors_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    rate_limit_response: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    error_summary: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    metadata_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)


class AnalystSymbolBackfillStatus(Base):
    __tablename__ = "analyst_symbol_backfill_status"
    __table_args__ = (
        UniqueConstraint("job_name", "symbol", name="uq_analyst_symbol_backfill_status_job_symbol"),
        Index("ix_analyst_symbol_backfill_status_job_attempted", "job_name", "last_attempted_at"),
        Index("ix_analyst_symbol_backfill_status_symbol", "symbol"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    job_name: Mapped[str] = mapped_column(Text, nullable=False)
    symbol: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(Text, default="unknown", server_default="unknown", nullable=False)
    rows_seen: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    records_inserted: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    records_updated: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    error_summary: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    last_attempted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class TickerFinancialsCache(Base):
    __tablename__ = "ticker_financials_cache"
    __table_args__ = (
        Index("ix_ticker_financials_cache_fetched_at", "fetched_at"),
    )

    symbol: Mapped[str] = mapped_column(Text, primary_key=True)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    payload_json: Mapped[str] = mapped_column(Text, nullable=False)
    fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class TickerContentCache(Base):
    __tablename__ = "ticker_content_cache"
    __table_args__ = (
        UniqueConstraint("content_type", "symbol", "window_key", name="uq_ticker_content_cache_type_symbol_window"),
        Index("ix_ticker_content_cache_symbol_type", "symbol", "content_type"),
        Index("ix_ticker_content_cache_fetched_at", "fetched_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    content_type: Mapped[str] = mapped_column(Text, nullable=False)
    symbol: Mapped[str] = mapped_column(Text, nullable=False)
    window_key: Mapped[str] = mapped_column(Text, default="latest", server_default="latest", nullable=False)
    cache_key: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    item_count: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    payload_json: Mapped[str] = mapped_column(Text, nullable=False)
    source: Mapped[str] = mapped_column(Text, default="fmp", server_default="fmp", nullable=False)
    fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class TickerContextBundleCache(Base):
    __tablename__ = "ticker_context_bundle_cache"
    __table_args__ = (
        Index("ix_ticker_context_bundle_symbol", "symbol"),
        Index("ix_ticker_context_bundle_expires_at", "expires_at"),
    )

    cache_key: Mapped[str] = mapped_column(Text, primary_key=True)
    symbol: Mapped[str] = mapped_column(Text, nullable=False)
    user_segment: Mapped[str] = mapped_column(Text, nullable=False)
    payload_json: Mapped[str] = mapped_column(Text, nullable=False)
    generated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    stale_after: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class InsightsSnapshot(Base):
    __tablename__ = "insights_snapshots"
    __table_args__ = (
        Index("ix_insights_snapshots_kind", "kind", unique=True),
        Index("ix_insights_snapshots_fetched_at", "fetched_at"),
    )

    kind: Mapped[str] = mapped_column(Text, primary_key=True)
    payload_json: Mapped[str] = mapped_column(Text, nullable=False)
    source: Mapped[str] = mapped_column(Text, default="fmp", server_default="fmp", nullable=False)
    fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class FredObservation(Base):
    __tablename__ = "fred_observations"
    __table_args__ = (
        Index("ix_fred_observations_series_date", "series_id", "observation_date"),
        Index("ix_fred_observations_fetched_at", "fetched_at"),
    )

    series_id: Mapped[str] = mapped_column(Text, primary_key=True)
    observation_date: Mapped[dt.date] = mapped_column(primary_key=True)
    value: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    source: Mapped[str] = mapped_column(Text, default="fred", server_default="fred", nullable=False)
    payload_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class MacroPositioningAsset(Base):
    __tablename__ = "macro_positioning_assets"
    __table_args__ = (
        Index("ix_macro_positioning_assets_asset_key", "asset_key"),
        Index("ix_macro_positioning_assets_positioning_date", "positioning_date"),
    )

    asset_key: Mapped[str] = mapped_column(Text, primary_key=True)
    display_name: Mapped[str] = mapped_column(Text, nullable=False)
    bias: Mapped[str] = mapped_column(Text, default="neutral", server_default="neutral", nullable=False)
    rating: Mapped[int] = mapped_column(default=3, server_default=text("3"), nullable=False)
    positioning_date: Mapped[dt.date] = mapped_column(nullable=False)
    payload_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class MacroPositioningCache(Base):
    __tablename__ = "macro_positioning_cache"
    __table_args__ = (
        Index("ix_macro_positioning_cache_symbol", "symbol", unique=True),
        Index("ix_macro_positioning_cache_updated", "updated"),
    )

    symbol: Mapped[str] = mapped_column(Text, primary_key=True)
    status: Mapped[str] = mapped_column(Text, default="ok", server_default="ok", nullable=False)
    overall: Mapped[str] = mapped_column(Text, default="neutral", server_default="neutral", nullable=False)
    rating: Mapped[int] = mapped_column(default=3, server_default=text("3"), nullable=False)
    summary: Mapped[str] = mapped_column(Text, nullable=False)
    drivers_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    mapped_sector: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    mapped_asset_class: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    updated: Mapped[dt.date] = mapped_column(nullable=False)
    generated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    source_refresh_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class MacroPositioningFeedEvent(Base):
    __tablename__ = "macro_positioning_feed_events"
    __table_args__ = (
        Index("ix_macro_positioning_feed_events_report_date", "report_date"),
        Index("ix_macro_positioning_feed_events_market_id", "market_id"),
        Index("ix_macro_positioning_feed_events_event_kind", "event_kind"),
    )

    event_id: Mapped[str] = mapped_column(Text, primary_key=True)
    report_date: Mapped[dt.date] = mapped_column(nullable=False)
    market_id: Mapped[str] = mapped_column(Text, nullable=False)
    market_name: Mapped[str] = mapped_column(Text, nullable=False)
    market_group: Mapped[str] = mapped_column(Text, nullable=False)
    positioning: Mapped[str] = mapped_column(Text, nullable=False)
    crowded: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"), nullable=False)
    weekly_change: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    percentile: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    trend: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    trend_weeks: Mapped[Optional[int]] = mapped_column(nullable=True)
    event_kind: Mapped[str] = mapped_column(Text, nullable=False)
    insight: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    summary: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    significance: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    is_summary: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"), nullable=False)
    generated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class FredSeriesRefresh(Base):
    __tablename__ = "fred_series_refreshes"
    __table_args__ = (
        Index("ix_fred_series_refreshes_refreshed_at", "last_refreshed_at"),
    )

    series_id: Mapped[str] = mapped_column(Text, primary_key=True)
    source: Mapped[str] = mapped_column(Text, default="fred", server_default="fred", nullable=False)
    status: Mapped[str] = mapped_column(Text, default="pending", server_default="pending", nullable=False)
    observation_count: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    latest_observation_date: Mapped[Optional[dt.date]]
    last_refreshed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class CikMeta(Base):
    __tablename__ = "cik_meta"

    cik: Mapped[str] = mapped_column(Text, primary_key=True)
    company_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=False),
        default=lambda: datetime.now(timezone.utc).replace(tzinfo=None),
        nullable=False,
    )


class TradeOutcome(Base):
    __tablename__ = "trade_outcomes"
    __table_args__ = (
        Index("ix_trade_outcomes_member_trade_date", "member_id", "trade_date"),
        Index("ix_trade_outcomes_status", "scoring_status"),
        Index("ix_trade_outcomes_symbol", "symbol"),
        Index("ix_trade_outcomes_benchmark_trade_date_member", "benchmark_symbol", "trade_date", "member_id"),
        Index(
            "ix_trade_outcomes_benchmark_status_trade_date_member",
            "benchmark_symbol",
            "scoring_status",
            "trade_date",
            "member_id",
        ),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    event_id: Mapped[int] = mapped_column(unique=True, index=True)
    member_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    member_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    symbol: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    trade_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    trade_date: Mapped[Optional[dt.date]]
    entry_price: Mapped[Optional[float]]
    entry_price_date: Mapped[Optional[dt.date]]
    current_price: Mapped[Optional[float]]
    current_price_date: Mapped[Optional[dt.date]]
    benchmark_symbol: Mapped[str] = mapped_column(Text, default="SPY", server_default="SPY")
    benchmark_entry_price: Mapped[Optional[float]]
    benchmark_current_price: Mapped[Optional[float]]
    return_pct: Mapped[Optional[float]]
    benchmark_return_pct: Mapped[Optional[float]]
    alpha_pct: Mapped[Optional[float]]
    holding_days: Mapped[Optional[int]]
    amount_min: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    amount_max: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    scoring_status: Mapped[str] = mapped_column(Text, default="ok", server_default="ok")
    scoring_error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    methodology_version: Mapped[str] = mapped_column(Text, default="congress_v1", server_default="congress_v1")
    computed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class ReplicatedPortfolioRun(Base):
    __tablename__ = "replicated_portfolio_runs"
    __table_args__ = (
        Index(
            "ix_replicated_portfolio_runs_lookup",
            "entity_type",
            "entity_id",
            "issuer_cik",
            "issuer_symbol",
            "mode",
            "lookback_days",
            "benchmark_symbol",
            "computed_at",
        ),
        Index("ix_replicated_portfolio_runs_entity", "entity_type", "entity_id"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    entity_type: Mapped[str] = mapped_column(Text)
    entity_id: Mapped[str] = mapped_column(Text)
    issuer_cik: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    issuer_symbol: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    mode: Mapped[str] = mapped_column(Text)
    lookback_days: Mapped[int]
    benchmark_symbol: Mapped[str] = mapped_column(Text, default="SPY", server_default="SPY")
    start_date: Mapped[dt.date]
    end_date: Mapped[dt.date]
    starting_value: Mapped[float] = mapped_column(Float, default=100000.0, server_default=text("100000.0"))
    ending_value: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    benchmark_ending_value: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    total_return_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    benchmark_return_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    alpha_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    cagr_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    max_drawdown_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    volatility_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    sharpe_ratio: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    win_rate_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    average_exposure_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    ending_cash_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    points_count: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    positions_count: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    skipped_events_count: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    status: Mapped[str] = mapped_column(Text, default="ok", server_default="ok")
    status_message: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    methodology_version: Mapped[str] = mapped_column(Text, default="replicated_portfolio_v4", server_default="replicated_portfolio_v4")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    computed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class ReplicatedPortfolioPoint(Base):
    __tablename__ = "replicated_portfolio_points"
    __table_args__ = (
        UniqueConstraint("run_id", "asof_date", name="uq_replicated_portfolio_points_run_date"),
        Index("ix_replicated_portfolio_points_run_date", "run_id", "asof_date"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    run_id: Mapped[int] = mapped_column(index=True)
    asof_date: Mapped[dt.date]
    strategy_value: Mapped[float] = mapped_column(Float)
    benchmark_value: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    strategy_return_pct: Mapped[float] = mapped_column(Float)
    benchmark_return_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    alpha_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    daily_return_pct: Mapped[float] = mapped_column(Float, default=0.0, server_default=text("0.0"))
    active_positions: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    exposure_pct: Mapped[float] = mapped_column(Float, default=0.0, server_default=text("0.0"))
    cash_pct: Mapped[float] = mapped_column(Float, default=100.0, server_default=text("100.0"))


class ReplicatedPortfolioPosition(Base):
    __tablename__ = "replicated_portfolio_positions"
    __table_args__ = (
        Index("ix_replicated_portfolio_positions_run_symbol", "run_id", "symbol"),
        Index("ix_replicated_portfolio_positions_event", "source_event_id"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    run_id: Mapped[int] = mapped_column(index=True)
    source_event_id: Mapped[Optional[int]] = mapped_column(nullable=True)
    symbol: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    side: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    entry_date: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    exit_date: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    entry_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    exit_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    shares: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    market_value: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    return_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    amount_min: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    amount_max: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    status: Mapped[str] = mapped_column(Text, default="open", server_default="open")
    skip_reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    confidence: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_document_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)


class ProviderUsageEvent(Base):
    __tablename__ = "provider_usage_events"
    __table_args__ = (
        Index("ix_provider_usage_provider_created", "provider", "created_at"),
        Index("ix_provider_usage_category_created", "category", "created_at"),
        Index("ix_provider_usage_source_created", "source", "created_at"),
        Index("ix_provider_usage_throttled_created", "throttled", "created_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    provider: Mapped[str] = mapped_column(Text, default="fmp", server_default="fmp")
    category: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    endpoint: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    symbol: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    route: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    cache_status: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    status_code: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    duration_ms: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    success: Mapped[bool] = mapped_column(default=True, server_default=text("true"))
    throttled: Mapped[bool] = mapped_column(default=False, server_default=text("false"))
    error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class ProviderSetting(Base):
    __tablename__ = "provider_settings"
    __table_args__ = (
        Index("ix_provider_settings_domain_key", "domain_key", unique=True),
        Index("ix_provider_settings_mode", "mode"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    domain_key: Mapped[str] = mapped_column(Text, nullable=False)
    active_provider: Mapped[str] = mapped_column(Text, nullable=False)
    fallback_provider: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    primary_endpoint_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    fallback_endpoint_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    primary_endpoint_contract_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    fallback_endpoint_contract_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    mode: Mapped[str] = mapped_column(Text, default="primary", server_default="primary", nullable=False)
    is_enabled: Mapped[bool] = mapped_column(default=True, server_default=text("true"), nullable=False)
    allow_external_live_fetch: Mapped[bool] = mapped_column(default=False, server_default=text("false"), nullable=False)
    allow_user_route_sync_fetch: Mapped[bool] = mapped_column(default=False, server_default=text("false"), nullable=False)
    builder_safe_required: Mapped[bool] = mapped_column(default=True, server_default=text("true"), nullable=False)
    notes: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    updated_by: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class ProviderSettingAuditLog(Base):
    __tablename__ = "provider_setting_audit_log"
    __table_args__ = (
        Index("ix_provider_setting_audit_domain_changed", "domain_key", "changed_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    domain_key: Mapped[str] = mapped_column(Text, nullable=False)
    previous_provider: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    new_provider: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    previous_mode: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    new_mode: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    changed_by: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    changed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)


class SymbolResolutionOverride(Base):
    __tablename__ = "symbol_resolution_overrides"
    __table_args__ = (
        Index("ix_symbol_resolution_override_lookup", "domain_key", "raw_symbol", "issuer_name", unique=True),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    domain_key: Mapped[str] = mapped_column(Text, nullable=False)
    raw_symbol: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    issuer_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    normalized_symbol: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    asset_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    updated_by: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class CongressDisclosureFiling(Base):
    __tablename__ = "congress_disclosure_filings"
    __table_args__ = (
        Index("ix_congress_disclosure_source_filing", "source_provider", "filing_id", unique=True),
        Index("ix_congress_disclosure_chamber_date", "chamber", "filing_date"),
        Index("ix_congress_disclosure_parser_status", "parser_status"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    source_provider: Mapped[str] = mapped_column(Text, nullable=False)
    chamber: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    filing_id: Mapped[str] = mapped_column(Text, nullable=False)
    source_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    document_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    document_hash: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    member_name_raw: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    member_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    filing_date: Mapped[Optional[dt.date]]
    report_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    amendment_flag: Mapped[bool] = mapped_column(default=False, server_default=text("false"), nullable=False)
    raw_metadata_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    raw_text_path: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    raw_blob_ref: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    parser_status: Mapped[str] = mapped_column(Text, default="pending", server_default="pending", nullable=False)
    parser_version: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    parser_confidence: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    last_parse_error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    discovered_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    parsed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class CongressTransactionNormalized(Base):
    __tablename__ = "congress_transactions_normalized"
    __table_args__ = (
        Index("ix_congress_txn_normalized_hash", "normalized_hash", unique=True),
        Index("ix_congress_txn_symbol_date", "ticker_normalized", "transaction_date"),
        Index("ix_congress_txn_member_date", "member_id", "transaction_date"),
        Index("ix_congress_txn_duplicate", "is_duplicate"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    filing_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    disclosure_filing_id: Mapped[Optional[int]]
    source_provider: Mapped[str] = mapped_column(Text, nullable=False)
    chamber: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    member_name_raw: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    member_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    owner_raw: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    owner_normalized: Mapped[str] = mapped_column(Text, default="unknown", server_default="unknown", nullable=False)
    transaction_date: Mapped[Optional[dt.date]]
    disclosure_date: Mapped[Optional[dt.date]]
    ticker_raw: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    ticker_normalized: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    issuer_name_raw: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    security_name_raw: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    asset_type_raw: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    asset_type_normalized: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    transaction_type_raw: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    transaction_type_normalized: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    amount_range_raw: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    amount_low: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    amount_high: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    source_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    document_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_line_ref: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    normalized_hash: Mapped[str] = mapped_column(Text, nullable=False)
    is_duplicate: Mapped[bool] = mapped_column(default=False, server_default=text("false"), nullable=False)
    duplicate_of_id: Mapped[Optional[int]]
    symbol_resolution_status: Mapped[str] = mapped_column(Text, default="unresolved", server_default="unresolved", nullable=False)
    parser_confidence: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class SecForm4Filing(Base):
    __tablename__ = "sec_form4_filings"
    __table_args__ = (
        Index("ix_sec_form4_accession", "accession_number", unique=True),
        Index("ix_sec_form4_issuer_filing_date", "issuer_cik", "filing_date"),
        Index("ix_sec_form4_parser_status", "parser_status"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    accession_number: Mapped[str] = mapped_column(Text, nullable=False)
    issuer_cik: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    issuer_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    issuer_trading_symbol: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    reporting_owner_cik: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    reporting_owner_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    filing_date: Mapped[Optional[dt.date]]
    source_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    xml_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    document_hash: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    raw_metadata_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    raw_xml_path: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    raw_xml_text: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    parser_status: Mapped[str] = mapped_column(Text, default="pending", server_default="pending", nullable=False)
    parser_version: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    parser_confidence: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    last_parse_error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    discovered_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    parsed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class InsiderTransactionNormalized(Base):
    __tablename__ = "insider_transactions_normalized"
    __table_args__ = (
        Index("ix_insider_txn_normalized_hash", "normalized_hash", unique=True),
        Index("ix_insider_txn_symbol_date", "ticker_normalized", "transaction_date"),
        Index("ix_insider_txn_owner_date", "reporting_owner_cik", "transaction_date"),
        Index("ix_insider_txn_duplicate", "is_duplicate"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    form4_filing_id: Mapped[Optional[int]]
    accession_number: Mapped[str] = mapped_column(Text, nullable=False)
    issuer_cik: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    issuer_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    ticker_raw: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    ticker_normalized: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    reporting_owner_cik: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    reporting_owner_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    owner_relationship_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    officer_title: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    is_director: Mapped[bool] = mapped_column(default=False, server_default=text("false"), nullable=False)
    is_officer: Mapped[bool] = mapped_column(default=False, server_default=text("false"), nullable=False)
    is_ten_percent_owner: Mapped[bool] = mapped_column(default=False, server_default=text("false"), nullable=False)
    transaction_date: Mapped[Optional[dt.date]]
    filing_date: Mapped[Optional[dt.date]]
    security_title: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    transaction_code: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    transaction_code_description: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    transaction_type_normalized: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    shares: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    value: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    acquired_disposed: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    shares_owned_following: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    direct_or_indirect: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    ownership_nature: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    is_derivative: Mapped[bool] = mapped_column(default=False, server_default=text("false"), nullable=False)
    footnotes_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    ten_b5_1_flag: Mapped[bool] = mapped_column(default=False, server_default=text("false"), nullable=False)
    normalized_hash: Mapped[str] = mapped_column(Text, nullable=False)
    is_duplicate: Mapped[bool] = mapped_column(default=False, server_default=text("false"), nullable=False)
    duplicate_of_id: Mapped[Optional[int]]
    parser_confidence: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class DataEnrichmentJob(Base):
    __tablename__ = "data_enrichment_jobs"
    __table_args__ = (
        UniqueConstraint("dedupe_key", name="uq_data_enrichment_jobs_dedupe_key"),
        Index("ix_data_enrichment_jobs_type_status", "job_type", "status"),
        Index("ix_data_enrichment_jobs_symbol", "symbol"),
        Index("ix_data_enrichment_jobs_status_next_run", "status", "next_run_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    job_type: Mapped[str] = mapped_column(Text, nullable=False)
    symbol: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    date_key: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    window_key: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    dedupe_key: Mapped[str] = mapped_column(Text, nullable=False)
    priority: Mapped[int] = mapped_column(default=100, server_default=text("100"), nullable=False)
    status: Mapped[str] = mapped_column(Text, default="queued", server_default="queued", nullable=False)
    attempts: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    max_attempts: Mapped[int] = mapped_column(default=5, server_default=text("5"), nullable=False)
    source: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    payload_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    next_run_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class HouseAnnualDisclosureDocument(Base):
    __tablename__ = "house_annual_disclosure_documents"
    __table_args__ = (
        Index("ix_house_annual_documents_member_year", "member_bioguide_id", "filing_year"),
        Index("ix_house_annual_documents_filing_date", "filing_date"),
        Index("ix_house_annual_documents_doc", "document_id", unique=True),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    source: Mapped[str] = mapped_column(Text, default="house_clerk_financial_disclosure", server_default="house_clerk_financial_disclosure")
    member_name: Mapped[str] = mapped_column(Text)
    member_bioguide_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    filing_year: Mapped[int]
    filing_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    report_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    document_id: Mapped[str] = mapped_column(Text)
    filing_date: Mapped[Optional[dt.date]]
    state_district: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    payload_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class HouseAnnualDisclosureHolding(Base):
    __tablename__ = "house_annual_disclosure_holdings"
    __table_args__ = (
        Index("ix_house_annual_holdings_member_symbol", "member_bioguide_id", "symbol"),
        Index("ix_house_annual_holdings_document", "document_row_id"),
        Index("ix_house_annual_holdings_filing_date", "filing_date"),
        UniqueConstraint(
            "document_id",
            "asset_name",
            "symbol",
            "owner",
            "value_range",
            "income_type",
            "income_range",
            name="uq_house_annual_holding_source_row",
        ),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    document_row_id: Mapped[int]
    source: Mapped[str] = mapped_column(Text, default="house_clerk_financial_disclosure", server_default="house_clerk_financial_disclosure")
    member_name: Mapped[str] = mapped_column(Text)
    member_bioguide_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    filing_year: Mapped[int]
    filing_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    filing_date: Mapped[Optional[dt.date]]
    report_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    document_id: Mapped[str] = mapped_column(Text)
    asset_name: Mapped[str] = mapped_column(Text)
    symbol: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    owner: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    asset_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    value_range: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    value_min: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    value_max: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    income_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    income_range: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    payload_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class CongressMemberAlias(Base):
    __tablename__ = "congress_member_aliases"
    __table_args__ = (
        Index("ix_congress_member_aliases_group_key", "group_key"),
        Index("ix_congress_member_aliases_chamber_group_key", "chamber", "group_key"),
    )

    alias_member_id: Mapped[str] = mapped_column(Text, primary_key=True)
    group_key: Mapped[str] = mapped_column(Text, nullable=False)
    authoritative_member_id: Mapped[str] = mapped_column(Text, nullable=False)
    member_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    member_slug: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    chamber: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    party: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    state: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )


class StrategyDefinition(Base):
    __tablename__ = "strategy_definitions"
    __table_args__ = (
        Index("ix_strategy_definitions_slug", "slug", unique=True),
        Index("ix_strategy_definitions_category_status", "category", "status"),
        Index("ix_strategy_definitions_featured", "is_featured", "sort_order"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    slug: Mapped[str] = mapped_column(Text, nullable=False)
    name: Mapped[str] = mapped_column(Text, nullable=False)
    category: Mapped[str] = mapped_column(Text, nullable=False)
    family: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    status: Mapped[str] = mapped_column(Text, default="draft", server_default="draft", nullable=False)
    access_tier: Mapped[str] = mapped_column(Text, default="premium", server_default="premium", nullable=False)
    is_featured: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"), nullable=False)
    sort_order: Mapped[int] = mapped_column(default=100, server_default=text("100"), nullable=False)
    short_description: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    walnut_take: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    methodology: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    rule_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    parameters_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    universe_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    tags_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    risk_notes_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    data_quality_confidence: Mapped[str] = mapped_column(Text, default="unknown", server_default="unknown", nullable=False)
    methodology_version: Mapped[str] = mapped_column(Text, nullable=False)
    created_by: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )
    published_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)


class StrategyBacktestRun(Base):
    __tablename__ = "strategy_backtest_runs"
    __table_args__ = (
        UniqueConstraint("strategy_id", "run_key", name="uq_strategy_backtest_runs_strategy_run_key"),
        Index("ix_strategy_backtest_runs_strategy_completed", "strategy_id", "completed_at"),
        Index("ix_strategy_backtest_runs_status", "status"),
        Index("ix_strategy_backtest_runs_score", "walnut_strategy_score"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    strategy_id: Mapped[int] = mapped_column(nullable=False)
    run_key: Mapped[str] = mapped_column(Text, nullable=False)
    run_type: Mapped[str] = mapped_column(Text, default="research", server_default="research", nullable=False)
    status: Mapped[str] = mapped_column(Text, default="pending", server_default="pending", nullable=False)
    started_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    completed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    backtest_start_date: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    backtest_end_date: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    benchmark: Mapped[str] = mapped_column(Text, default="SPY", server_default="SPY", nullable=False)
    methodology_version: Mapped[str] = mapped_column(Text, nullable=False)
    code_version: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    dataset_versions_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    parameters_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    universe_hash: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    universe_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    execution_timing: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    fee_bps_per_side: Mapped[float] = mapped_column(Float, default=0.0, server_default=text("0"), nullable=False)
    slippage_bps_per_side: Mapped[float] = mapped_column(Float, default=0.0, server_default=text("0"), nullable=False)
    metrics_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    diagnostics_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    walnut_strategy_score: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    data_quality_confidence: Mapped[str] = mapped_column(Text, default="unknown", server_default="unknown", nullable=False)
    error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class StrategyPerformanceSnapshot(Base):
    __tablename__ = "strategy_performance_snapshots"
    __table_args__ = (
        UniqueConstraint("strategy_id", "run_id", "as_of_date", "period", name="uq_strategy_perf_snapshot_period"),
        Index("ix_strategy_perf_snapshots_strategy_period", "strategy_id", "period", "as_of_date"),
        Index("ix_strategy_perf_snapshots_score", "walnut_strategy_score"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    strategy_id: Mapped[int] = mapped_column(nullable=False)
    run_id: Mapped[int] = mapped_column(nullable=False)
    as_of_date: Mapped[dt.date] = mapped_column(nullable=False)
    period: Mapped[str] = mapped_column(Text, nullable=False)
    total_return_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    cagr_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    benchmark_return_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    benchmark_cagr_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    alpha_cagr_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    beta: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    sharpe: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    sortino: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    max_drawdown_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    annualized_volatility_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    win_rate_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    trade_count: Mapped[Optional[int]] = mapped_column(nullable=True)
    independent_signal_count: Mapped[Optional[int]] = mapped_column(nullable=True)
    avg_holdings: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    turnover_events: Mapped[Optional[int]] = mapped_column(nullable=True)
    rolling_12m_beating_spy_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    walnut_strategy_score: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    metrics_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class StrategyEquityCurvePoint(Base):
    __tablename__ = "strategy_equity_curve_points"
    __table_args__ = (
        UniqueConstraint("run_id", "date", name="uq_strategy_equity_curve_run_date"),
        Index("ix_strategy_equity_curve_strategy_date", "strategy_id", "date"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    strategy_id: Mapped[int] = mapped_column(nullable=False)
    run_id: Mapped[int] = mapped_column(nullable=False)
    date: Mapped[dt.date] = mapped_column(nullable=False)
    strategy_value: Mapped[float] = mapped_column(Float, nullable=False)
    benchmark_value: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    drawdown_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    active_holdings: Mapped[Optional[int]] = mapped_column(nullable=True)
    # Kept separately from lot count so public charts use the same ticker-level
    # definition as the current model-positions table.
    active_tickers: Mapped[Optional[int]] = mapped_column(nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class StrategyHoldingsSnapshot(Base):
    __tablename__ = "strategy_holdings_snapshots"
    __table_args__ = (
        UniqueConstraint("strategy_id", "run_id", "as_of_date", name="uq_strategy_holdings_snapshot_date"),
        Index("ix_strategy_holdings_snapshots_strategy_date", "strategy_id", "as_of_date"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    strategy_id: Mapped[int] = mapped_column(nullable=False)
    run_id: Mapped[int] = mapped_column(nullable=False)
    as_of_date: Mapped[dt.date] = mapped_column(nullable=False)
    holdings_count: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    total_weight_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    cash_weight_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    generated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    diagnostics_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)


class StrategyHoldingRow(Base):
    __tablename__ = "strategy_holding_rows"
    __table_args__ = (
        UniqueConstraint("snapshot_id", "symbol", name="uq_strategy_holding_rows_snapshot_symbol"),
        Index("ix_strategy_holding_rows_strategy_symbol", "strategy_id", "symbol"),
        Index("ix_strategy_holding_rows_snapshot_rank", "snapshot_id", "rank"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    strategy_id: Mapped[int] = mapped_column(nullable=False)
    snapshot_id: Mapped[int] = mapped_column(nullable=False)
    run_id: Mapped[int] = mapped_column(nullable=False)
    symbol: Mapped[str] = mapped_column(Text, nullable=False)
    company_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    sector: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    rank: Mapped[Optional[int]] = mapped_column(nullable=True)
    weight_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    entry_date: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    avg_entry_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    last_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    return_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    source_signal_count: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    source_signals_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    payload_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class StrategyCurrentHolding(Base):
    __tablename__ = "strategy_current_holdings"
    __table_args__ = (
        UniqueConstraint("strategy_id", "symbol", name="uq_strategy_current_holdings_strategy_symbol"),
        Index("ix_strategy_current_holdings_strategy_rank", "strategy_id", "rank"),
        Index("ix_strategy_current_holdings_symbol", "symbol"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    strategy_id: Mapped[int] = mapped_column(nullable=False)
    run_id: Mapped[int] = mapped_column(nullable=False)
    as_of_date: Mapped[dt.date] = mapped_column(nullable=False)
    symbol: Mapped[str] = mapped_column(Text, nullable=False)
    company_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    sector: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    rank: Mapped[Optional[int]] = mapped_column(nullable=True)
    weight_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    entry_date: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    last_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    return_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    source_signal_count: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    source_signals_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    payload_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class StrategyVersion(Base):
    """An immutable, publishable methodology revision for a strategy."""

    __tablename__ = "strategy_versions"
    __table_args__ = (
        UniqueConstraint("strategy_id", "version", name="uq_strategy_versions_strategy_version"),
        Index("ix_strategy_versions_strategy_effective", "strategy_id", "effective_from", "effective_to"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    strategy_id: Mapped[int] = mapped_column(nullable=False)
    version: Mapped[int] = mapped_column(nullable=False)
    status: Mapped[str] = mapped_column(Text, default="draft", server_default="draft", nullable=False)
    rules_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    parameters_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    universe_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    methodology: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    effective_from: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    effective_to: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    created_by: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class StrategyEvaluationRun(Base):
    """One prospective evaluation/rebalance attempt. Historical research stays in StrategyBacktestRun."""

    __tablename__ = "strategy_evaluation_runs"
    __table_args__ = (
        UniqueConstraint("strategy_id", "idempotency_key", name="uq_strategy_evaluation_runs_idempotency"),
        Index("ix_strategy_evaluation_runs_strategy_evaluated", "strategy_id", "evaluation_date"),
        Index("ix_strategy_evaluation_runs_status", "status", "scheduled_for"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    strategy_id: Mapped[int] = mapped_column(nullable=False)
    strategy_version_id: Mapped[int] = mapped_column(nullable=False)
    idempotency_key: Mapped[str] = mapped_column(Text, nullable=False)
    evaluation_date: Mapped[dt.date] = mapped_column(nullable=False)
    scheduled_for: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    executed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    status: Mapped[str] = mapped_column(Text, default="pending", server_default="pending", nullable=False)
    universe_count: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    qualifying_count: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    metadata_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class StrategyLiveHolding(Base):
    """Current prospective model holdings, kept separate from historical research snapshots."""

    __tablename__ = "strategy_live_holdings"
    __table_args__ = (
        UniqueConstraint("strategy_id", "symbol", name="uq_strategy_live_holdings_strategy_symbol"),
        Index("ix_strategy_live_holdings_strategy_rank", "strategy_id", "rank"),
        Index("ix_strategy_live_holdings_strategy_as_of", "strategy_id", "as_of_date"),
        Index("ix_strategy_live_holdings_symbol", "symbol"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    strategy_id: Mapped[int] = mapped_column(nullable=False)
    strategy_version_id: Mapped[int] = mapped_column(nullable=False)
    strategy_run_id: Mapped[int] = mapped_column(nullable=False)
    opening_trade_id: Mapped[int] = mapped_column(nullable=False)
    security_id: Mapped[Optional[int]] = mapped_column(nullable=True)
    symbol: Mapped[str] = mapped_column(Text, nullable=False)
    ticker_at_time: Mapped[str] = mapped_column(Text, nullable=False)
    company_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    sector: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    rank: Mapped[Optional[int]] = mapped_column(nullable=True)
    weight_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    entry_date: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    entry_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    score: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    source_count: Mapped[Optional[int]] = mapped_column(nullable=True)
    qualification_snapshot_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    as_of_date: Mapped[dt.date] = mapped_column(nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class StrategyTrade(Base):
    """Auditable model-portfolio trade or rebalance change generated by a live evaluation."""

    __tablename__ = "strategy_trades"
    __table_args__ = (
        UniqueConstraint("strategy_run_id", "symbol", "action", name="uq_strategy_trades_run_symbol_action"),
        Index("ix_strategy_trades_strategy_effective", "strategy_id", "effective_date"),
        Index("ix_strategy_trades_strategy_status", "strategy_id", "status"),
        Index("ix_strategy_trades_symbol_effective", "symbol", "effective_date"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    strategy_id: Mapped[int] = mapped_column(nullable=False)
    strategy_version_id: Mapped[int] = mapped_column(nullable=False)
    strategy_run_id: Mapped[int] = mapped_column(nullable=False)
    security_id: Mapped[Optional[int]] = mapped_column(nullable=True)
    symbol: Mapped[str] = mapped_column(Text, nullable=False)
    ticker_at_time: Mapped[str] = mapped_column(Text, nullable=False)
    action: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(Text, default="open", server_default="open", nullable=False)
    signal_date: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    effective_date: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    entry_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    exit_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    weight_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    score_at_entry: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    score_at_exit: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    source_count_at_entry: Mapped[Optional[int]] = mapped_column(nullable=True)
    qualification_snapshot_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    exit_reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class StrategyHistoricalTransaction(Base):
    """Immutable historical portfolio records from a reproducible backtest run."""

    __tablename__ = "strategy_historical_transactions"
    __table_args__ = (
        UniqueConstraint("strategy_run_id", "source_key", name="uq_strategy_historical_transactions_run_source"),
        Index("ix_strategy_historical_transactions_strategy_effective", "strategy_id", "effective_date"),
        Index("ix_strategy_historical_transactions_run_effective", "strategy_run_id", "effective_date"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    strategy_id: Mapped[int] = mapped_column(nullable=False)
    strategy_run_id: Mapped[int] = mapped_column(nullable=False)
    source_key: Mapped[str] = mapped_column(Text, nullable=False)
    record_type: Mapped[str] = mapped_column(Text, nullable=False)
    symbol: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    ticker_at_time: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    action: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    effective_date: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    entry_date: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    exit_date: Mapped[Optional[dt.date]] = mapped_column(nullable=True)
    entry_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    exit_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    return_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    weight_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    source_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    confidence: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    payload_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class StrategyEvent(Base):
    """Canonical, idempotent event stream for email today and API/webhooks later."""

    __tablename__ = "strategy_events"
    __table_args__ = (
        UniqueConstraint("dedupe_key", name="uq_strategy_events_dedupe_key"),
        Index("ix_strategy_events_strategy_occurred", "strategy_id", "occurred_at"),
        Index("ix_strategy_events_type_occurred", "event_type", "occurred_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    strategy_id: Mapped[int] = mapped_column(nullable=False)
    strategy_version_id: Mapped[int] = mapped_column(nullable=False)
    strategy_run_id: Mapped[Optional[int]] = mapped_column(nullable=True)
    strategy_trade_id: Mapped[Optional[int]] = mapped_column(nullable=True)
    security_id: Mapped[Optional[int]] = mapped_column(nullable=True)
    symbol: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    ticker_at_time: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    event_type: Mapped[str] = mapped_column(Text, nullable=False)
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    dedupe_key: Mapped[str] = mapped_column(Text, nullable=False)
    payload_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class StrategySubscription(Base):
    __tablename__ = "strategy_subscriptions"
    __table_args__ = (
        UniqueConstraint("user_id", "strategy_id", name="uq_strategy_subscriptions_user_strategy"),
        Index("ix_strategy_subscriptions_strategy_active", "strategy_id", "is_active"),
        Index("ix_strategy_subscriptions_user_active", "user_id", "is_active"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    user_id: Mapped[int] = mapped_column(nullable=False)
    strategy_id: Mapped[int] = mapped_column(nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, server_default=text("true"), nullable=False)
    email_enabled: Mapped[bool] = mapped_column(Boolean, default=True, server_default=text("true"), nullable=False)
    delivery_mode: Mapped[str] = mapped_column(Text, default="daily", server_default="daily", nullable=False)
    event_types_json: Mapped[str] = mapped_column(Text, default="[\"trade_added\",\"trade_exited\",\"rebalance_completed\"]", nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class StrategyEventDelivery(Base):
    __tablename__ = "strategy_event_deliveries"
    __table_args__ = (
        UniqueConstraint("idempotency_key", name="uq_strategy_event_deliveries_idempotency"),
        Index("ix_strategy_event_deliveries_event_status", "strategy_event_id", "status"),
        Index("ix_strategy_event_deliveries_subscription_status", "subscription_id", "status"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    strategy_event_id: Mapped[int] = mapped_column(nullable=False)
    subscription_id: Mapped[int] = mapped_column(nullable=False)
    channel: Mapped[str] = mapped_column(Text, default="email", server_default="email", nullable=False)
    idempotency_key: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(Text, default="pending", server_default="pending", nullable=False)
    attempts: Mapped[int] = mapped_column(default=0, server_default=text("0"), nullable=False)
    provider_message_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    last_attempt_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    delivered_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class StrategyModelChart(Base):
    """Rebuildable daily accounting cache; never replaces a historical research run."""
    __tablename__ = "strategy_model_charts"
    strategy_id: Mapped[int] = mapped_column(primary_key=True)
    payload_json: Mapped[str] = mapped_column(Text, default="{}", nullable=False)
