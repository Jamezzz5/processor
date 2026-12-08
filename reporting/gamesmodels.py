# coding: utf-8
"""Games-database models — the ``games`` schema on the steam/games DB.

A canonical ``game`` dimension carrying one identity column per source
(Steam appid, community-registry slug, OpenCritic id, IGDB id, Newzoo
title) plus per-source fact tables, so the entire audience/gaming
landscape joins relationally. Facts keep raw source titles alongside the nullable
``gameid`` FK — unmatched rows are stored, never dropped, and matching
improves over time. All ``DateTime``/``Date`` stamps are naive UTC —
writers strip tzinfo from aware UTC datetimes. Schema changes go through
the dedicated alembic environment at the repo root (``alembic.ini`` /
``alembic/``), not ``create_all``. Column ``comment``s land as Postgres
``COMMENT ON`` — they are what an LLM/text-to-SQL reader inspecting the
information schema actually sees, so they carry the non-obvious
semantics.
"""
from sqlalchemy import BigInteger, Boolean, Column, Date, DateTime,\
    ForeignKey, Index, Integer, JSON, Numeric, Text, UniqueConstraint
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import relationship, declarative_base

Base = declarative_base()
metadata = Base.metadata
# BIGSERIAL on Postgres; plain INTEGER on sqlite (the only PK type it
# autoincrements), so the same models back unit tests.
BigIntPk = BigInteger().with_variant(Integer, 'sqlite')


class Game(Base):
    __tablename__ = 'game'
    __table_args__ = (
        UniqueConstraint('registry_slug', name='uq_game_registry_slug'),
        UniqueConstraint('steam_appid', name='uq_game_steam_appid'),
        UniqueConstraint('opencritic_id', name='uq_game_opencritic_id'),
        UniqueConstraint('igdb_id', name='uq_game_igdb_id'),
        {'schema': 'games',
         'comment': 'Canonical game dimension; one identity column per '
                    'source, filled in as sources are matched.'},
    )

    gameid = Column(BigIntPk, primary_key=True)
    canonical_name = Column(Text, nullable=False)
    franchise = Column(Text)
    publisher = Column(Text)
    developer = Column(Text)
    primary_genre = Column(Text)
    release_date = Column(
        Text, comment='Raw source display string ("Q4 2026", "Coming '
                      'soon"), not a parseable date.')
    steam_appid = Column(BigInteger)
    registry_slug = Column(Text)
    opencritic_id = Column(BigInteger)
    igdb_id = Column(BigInteger)
    cover_image_id = Column(
        Text, comment='IGDB cover image id; render via images.igdb.com'
                      '/igdb/image/upload/t_cover_big/{id}.jpg.')
    newzoo_title = Column(
        Text, comment='Raw Newzoo Top-500 title this game matched; a '
                      'match hint, not an identity.')
    first_seen_at = Column(DateTime,
                           comment='Naive UTC; when the row was created.')
    updated_at = Column(DateTime,
                        comment='Naive UTC; last touch by any source.')
    gameevents = relationship('GameEvent', backref='game', lazy='dynamic')


class GameEvent(Base):
    """Steam time-series fact — one observation per appid per steapi
    run (successor of the old steam project's ``gameevents``)."""
    __tablename__ = 'game_event'
    __table_args__ = (
        UniqueConstraint('gameid', 'eventdate', name='uq_game_event_obs'),
        Index('ix_game_event_eventdate', 'eventdate'),
        {'schema': 'games',
         'comment': 'Steam time-series fact; one observation per game '
                    'per steapi run. Sample measures come from a random '
                    'ownership sample, not full population.'},
    )

    gameeventid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    nullable=False)
    eventdate = Column(DateTime, nullable=False,
                       comment='Naive UTC run timestamp.')
    player_count = Column(Numeric)
    owners_in_sample = Column(Numeric)
    wishlists_in_sample = Column(Numeric)
    avg_achievement_pct = Column(Numeric)
    review_score = Column(Numeric)
    review_score_desc = Column(Text)
    total_positive = Column(Numeric)
    total_negative = Column(Numeric)
    total_reviews = Column(Numeric)
    price = Column(Numeric)


class ReviewRollup(Base):
    """Steam monthly positive/negative review volumes."""
    __tablename__ = 'review_rollup'
    __table_args__ = (
        UniqueConstraint('gameid', 'month_start',
                         name='uq_review_rollup_month'),
        Index('ix_review_rollup_month', 'month_start'),
        {'schema': 'games',
         'comment': 'Steam monthly review rollup; positive/negative '
                    'review counts per game per month from the store '
                    'appreviewhistogram endpoint.'},
    )

    reviewrollupid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    nullable=False)
    month_start = Column(Date, nullable=False,
                         comment='UTC month start of the rollup.')
    positive = Column(Numeric,
                      comment='Reviews recommending the title that '
                              'month (recommendations_up).')
    negative = Column(Numeric,
                      comment='Reviews not recommending the title that '
                              'month (recommendations_down).')
    updated_at = Column(DateTime,
                        comment='Naive UTC; last sweep that refreshed '
                                'this row - the lane recency column, '
                                'since month_start ages by '
                                'construction.')


class NewzooEngagement(Base):
    """Newzoo Top-500 fact — one row per title per (family, market,
    month) drop; raw title columns survive unmatched joins."""
    __tablename__ = 'newzoo_engagement'
    __table_args__ = (
        UniqueConstraint('family', 'market', 'period', 'title',
                         name='uq_newzoo_engagement_drop'),
        Index('ix_newzoo_engagement_gameid', 'gameid'),
        {'schema': 'games',
         'comment': 'Newzoo Top-500 fact; one row per title per '
                    '(family, market, month) drop.'},
    )

    newzooengagementid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    comment='NULL = title not yet matched to the game '
                            'dim; the raw title columns are retained.')
    title = Column(Text, nullable=False)
    publisher = Column(Text)
    franchise = Column(Text)
    genre = Column(Text)
    subgenre = Column(Text)
    release_date = Column(Text)
    family = Column(Text, nullable=False)
    market = Column(Text, nullable=False)
    period = Column(Text, nullable=False,
                    comment='Month of the drop, YYYY-MM.')
    rank = Column(Numeric)
    player_share = Column(Numeric)
    mau = Column(Numeric)
    mau_growth = Column(Numeric)
    stickiness = Column(Numeric)
    avg_monthly_playtime = Column(Numeric)
    churn_pct = Column(Numeric)
    acquisition_pct = Column(Numeric)
    steam_wishlists = Column(
        Numeric,
        comment='Steam wishlist count carried through the Newzoo MAU '
                'export - the only automated wishlist source.')
    steam_followers = Column(
        Numeric,
        comment='Steam follower count carried through the Newzoo MAU '
                'export; the daily sheet-fed count lives on '
                'community_snapshot.')


class CommunitySnapshot(Base):
    """Community-registry fact — one row per game per ingest day."""
    __tablename__ = 'community_snapshot'
    __table_args__ = (
        UniqueConstraint('gameid', 'snapshot_date',
                         name='uq_community_snapshot_day'),
        Index('ix_community_snapshot_date', 'snapshot_date'),
        {'schema': 'games'},
    )

    communitysnapshotid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    nullable=False)
    snapshot_date = Column(Date, nullable=False,
                           comment='UTC ingest date.')
    rank = Column(Numeric)
    tier = Column(Text)
    global_mau = Column(Numeric)
    mau_growth = Column(Numeric)
    avg_stickiness = Column(Numeric)
    lifetime_players = Column(Numeric)
    steam_reviews = Column(Numeric)
    steam_positive_pct = Column(Numeric)
    steam_followers = Column(Numeric)
    gamalytic_wishlists = Column(Numeric)
    gamalytic_players = Column(Numeric)
    gamalytic_revenue = Column(Numeric)
    gamalytic_playtime = Column(Numeric)
    discord_members = Column(Numeric)
    reddit_members = Column(Numeric)
    youtube_subscribers = Column(Numeric)
    open_critic_score = Column(Numeric)
    twitch_viewers = Column(
        Numeric, comment='Concurrent viewers on the title\'s Twitch '
                         'category (Helix Get Streams, top pages '
                         'summed) — a point-in-time sample at the '
                         'nightly run hour, not a peak.')
    reddit_active_users = Column(
        Numeric, comment="Retired: Reddit's about answer no longer "
                         'carries active_user_count, so nothing '
                         'writes this. Drop once no deployed code '
                         'reads it.')
    steam_total_reviews = Column(
        Numeric, comment='Lifetime Steam review count (appreviews '
                         'summary) - the review-stats lane\'s own '
                         'liveness column; steam_positive_pct is '
                         'shared with the curated registry sheet.')
    youtube_recent_views = Column(
        Numeric, comment='Total views on the linked official '
                         'channel\'s uploads published in the '
                         'trailing 90 days - a level, not a rate. '
                         'Week-over-week deltas are the view '
                         'velocity; videos aging out of the window '
                         'can dip the level, so deltas clip at zero.')
    youtube_video_count = Column(
        Numeric, comment='Uploads on the linked official channel in '
                         'the trailing 90 days.')
    discord_online = Column(
        Numeric, comment='Members online on the linked Discord server '
                         '(invite approximate_presence_count) at the '
                         'nightly sample - a point-in-time count.')
    steam_offtopic_reviews = Column(
        Numeric, comment='Reviews Steam hides as off-topic activity: '
                         'the filter_offtopic_activity=0 total minus '
                         'the default total. A rising count is a '
                         'review-bomb signal, never a sentiment input.')
    x_posts = Column(
        Numeric, comment='Posts on X that UTC day matching the title\'s '
                         'names and hashtags, reposts excluded - X\'s '
                         'own count from counts/recent. A shared name '
                         'is qualified with game words, so it can '
                         'undercount. Context, never scored.')


class CommunityLink(Base):
    """Per-platform community handle for a game — where the live
    lanes look. ``source`` is the provenance rule: ``curated`` rows
    (registry sheet) always win; ``derived`` rows (auto-search) may
    never overwrite them."""
    __tablename__ = 'community_link'
    __table_args__ = (
        UniqueConstraint('gameid', 'platform',
                         name='uq_community_link_game_platform'),
        {'schema': 'games',
         'comment': 'Per-platform community handle per game; curated '
                    'rows always beat derived ones.'},
    )

    communitylinkid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    nullable=False)
    platform = Column(Text, nullable=False,
                      comment="'twitch' | 'reddit' | 'youtube'.")
    handle = Column(
        Text, comment='Twitch category name / subreddit without the '
                      'r/ prefix / YouTube channel title.')
    external_id = Column(
        Text, comment='Twitch category id / YouTube channel id; NULL '
                      'for Reddit (the handle is the id).')
    source = Column(
        Text, nullable=False,
        comment="'curated' (registry sheet) or 'derived' "
                '(auto-search); derived never overwrites curated.')
    derived_at = Column(DateTime,
                        comment='Naive UTC; when auto-derivation last '
                                'confirmed this handle.')
    updated_at = Column(DateTime,
                        comment='Naive UTC; last touch by any writer.')


class CriticScore(Base):
    """OpenCritic fact — one row per matched game per API check."""
    __tablename__ = 'critic_score'
    __table_args__ = (
        UniqueConstraint('gameid', 'checked_at',
                         name='uq_critic_score_check'),
        {'schema': 'games'},
    )

    criticscoreid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    nullable=False)
    opencritic_id = Column(BigInteger, nullable=False)
    checked_at = Column(DateTime, nullable=False,
                        comment='Naive UTC API-check timestamp.')
    top_critic_score = Column(Numeric)
    percent_recommended = Column(Numeric)
    num_reviews = Column(Numeric)
    num_top_critic_reviews = Column(Numeric)
    median_score = Column(Numeric)
    percentile = Column(Numeric)
    tier = Column(Text)
    url = Column(Text)


class GameRelease(Base):
    """IGDB release-calendar row — one per title from the nightly
    windowed sweep of upcoming/recent releases; the natural key is the
    IGDB id, so a rerun updates the expected date in place (slips
    self-correct; no date history is kept)."""
    __tablename__ = 'game_release'
    __table_args__ = (
        UniqueConstraint('igdb_id', name='uq_game_release_igdb'),
        Index('ix_game_release_gameid', 'gameid'),
        Index('ix_game_release_date', 'release_date'),
        {'schema': 'games',
         'comment': 'IGDB release calendar; one row per title from the '
                    'nightly windowed sweep, release_date is the '
                    'current expectation and self-corrects on rerun.'},
    )

    gamereleaseid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    comment='NULL = title not yet matched to the game '
                            'dim; the raw title is retained.')
    igdb_id = Column(BigInteger, nullable=False)
    title = Column(Text, nullable=False)
    slug = Column(Text)
    release_date = Column(Date,
                          comment='Current expected date parsed from '
                                  'IGDB first_release_date.')
    hypes = Column(Numeric,
                   comment='IGDB hype count (pre-release follows).')
    genres = Column(Text, comment='Comma-joined IGDB genre names.')
    platforms = Column(Text,
                       comment='Comma-joined IGDB platform names.')
    url = Column(Text)
    cover_image_id = Column(
        Text, comment='IGDB cover image id; render via images.igdb.com'
                      '/igdb/image/upload/t_cover_big/{id}.jpg.')
    first_seen_at = Column(DateTime,
                           comment='Naive UTC; when the row was created.')
    updated_at = Column(DateTime,
                        comment='Naive UTC; last sweep that saw it.')


class TitleRank(Base):
    """One source's global ranking of a title on one day — the fact the
    automated title universe is built from.

    Every ranking source lands here in its own units (``value`` /
    ``value_label``) beside the ordinal ``rank`` that makes sources
    comparable. Rows keep the raw source title next to a nullable
    ``gameid`` so a title can be ranked *before* it exists in the dim —
    which is the point: promotion reads this table to decide what to
    create.
    """
    __tablename__ = 'title_rank'
    __table_args__ = (
        UniqueConstraint('source', 'rank_date', 'title',
                         name='uq_title_rank_obs'),
        Index('ix_title_rank_date', 'rank_date'),
        Index('ix_title_rank_gameid', 'gameid'),
        {'schema': 'games',
         'comment': 'Per-source daily global title ranking — the input '
                    'the automated title universe is promoted from. '
                    'rank is ordinal within (source, rank_date); value '
                    'is that source\'s own magnitude and value_label '
                    'names its unit.'},
    )

    titlerankid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    comment='NULL = title not yet promoted into the game '
                            'dim; the raw title is retained.')
    source = Column(
        Text, nullable=False,
        comment="Ranking source. The IGDB popularity types "
                "('igdb:visits', 'igdb:want-to-play', 'igdb:playing', "
                "'igdb:played') are derived from /v4/popularity_types at "
                "runtime, so a type IGDB adds later arrives without a "
                "code change. Also 'league' (our own derived title "
                "league), 'igdb-release', 'brandtracker', 'registry' and "
                "'newzoo'.")
    rank_date = Column(Date, nullable=False,
                       comment='UTC date the reading was taken.')
    title = Column(Text, nullable=False,
                   comment='Raw title as this source spells it.')
    slug = Column(Text)
    rank = Column(Numeric, nullable=False,
                  comment='1-based ordinal within (source, rank_date).')
    value = Column(Numeric,
                   comment="The source's own magnitude behind the rank "
                           '(IGDB popularity value, league score, MAU). '
                           'NULL when the source publishes an order '
                           'only.')
    value_label = Column(Text,
                         comment="Unit of value — 'igdb_popularity', "
                                 "'league_score', 'mau'.")
    igdb_id = Column(BigInteger,
                     comment='Identity the promoter prefers over a name '
                             'match, when the source carries one.')
    steam_appid = Column(BigInteger)
    updated_at = Column(DateTime,
                        comment='Naive UTC; last run that saw this row.')


class TitleScore(Base):
    """Daily competitive-score snapshot — one row per tracked title per
    day, persisting the brandtracker dimension scores and the
    competitive league so trend history exists without a human opening
    the tab."""
    __tablename__ = 'title_score'
    __table_args__ = (
        UniqueConstraint('score_date', 'title',
                         name='uq_title_score_day'),
        Index('ix_title_score_gameid', 'gameid'),
        {'schema': 'games',
         'comment': 'Daily competitive snapshot; brandtracker '
                    'rank-normal dimension scores + share-of-voice '
                    'league per tracked title. A score is a position '
                    'within the set scored that day, not the whole '
                    'market.'},
    )

    titlescoreid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    comment='NULL = title not yet matched to the game '
                            'dim; the raw title is retained.')
    score_date = Column(Date, nullable=False, comment='UTC snapshot date.')
    title = Column(Text, nullable=False,
                   comment='Raw tracked title (Newzoo productname).')
    primary_period = Column(Text, comment='Scored month, YYYY-MM.')
    comparison_period = Column(Text, comment='Comparison month, YYYY-MM.')
    genre = Column(Text, comment='Genre of the tracked title, '
                                 'denormalised at snapshot time: '
                                 'latest Newzoo drop (best rank wins) '
                                 'else the game dim. NULL = no genre '
                                 'known. Pre-column history is '
                                 'backfilled fill-only from the '
                                 'then-current taxonomy.')
    influence = Column(Numeric)
    engagement = Column(Numeric)
    momentum = Column(Numeric)
    composite = Column(
        Numeric, comment='Mean of the composite dimensions the title '
                         'carries, each the weighted mean of its '
                         'signals\' rank-normal scores, on a ±100 '
                         'scale.')
    headline_metric = Column(
        Text, comment='Metric the current/prior/share columns read on.')
    current = Column(Numeric)
    prior = Column(Numeric)
    share = Column(Numeric, comment='Share of voice across tracked set.')
    share_delta = Column(Numeric)
    movement = Column(Text, comment='Label Surging..Falling.')
    set_size = Column(
        Integer, comment='How many titles that day\'s z-scores were '
                         'taken against. The composite is a position '
                         'within that field, not an absolute rating, so '
                         'rows carrying different set_size values are '
                         'not directly comparable — the field widened '
                         'when the automated title universe landed.')
    signals = Column(
        Integer, comment='How many metrics the composite dimensions '
                         'actually read — the evidence the score '
                         'stands on. Under the kernel\'s minimum the '
                         'title is thin: it keeps its number, ranks '
                         'behind every fully scored title and sits the '
                         'daily board out. NULL on rows scored before '
                         'the column; Rescore Title Scores fills '
                         'them.')
    satisfaction = Column(
        Numeric, comment='Weighted z-score of the reception signals '
                         '(Steam positive review share). Reported '
                         'beside the composite, never summed into it. '
                         'NULL on rows scored before the column.')
    inputs = Column(
        JSON().with_variant(JSONB, 'postgresql'),
        comment='Every metric behind the row\'s scores: {metric: '
                '{value, prior, z, weight, dimension}} — the month '
                'mean, the comparison month\'s mean, its rank-normal '
                'score against that day\'s field, the weight it '
                'carried and the dimension it rode. Roughly 19 metrics '
                'per title per day. NULL on rows scored before the '
                'column.')


class GwiAffinity(Base):
    """One GWI crosstab cell — an item read for one audience cohort.
    Audience-keyed, not game-keyed; mirrors ``extract_facts`` output.

    One row per (market, gender, base, cohort, category, name): the
    whole crosstab, not just the over-indexers. Storing only the top
    affinities answers "what is unusual about them?" and nothing else
    — penetration questions and the categories that index ~100 by
    construction (Game Playing Frequency, Session Length) need every
    cell. ``base`` is the crosstab's audience definition, so an 'All
    Internet Users' base is the sizing reference, NOT an audience:
    its denominator is far broader and it outranks every real base if
    pooled with them.
    """
    __tablename__ = 'gwi_affinity'
    __table_args__ = (
        UniqueConstraint('market', 'gender', 'base', 'cohort', 'category',
                         'name', name='uq_gwi_affinity_item'),
        Index('ix_gwi_affinity_scope', 'market', 'cohort', 'category'),
        Index('ix_gwi_affinity_name', 'name'),
        {'schema': 'games',
         'comment': 'GWI crosstab cell per audience cohort; '
                    'audience-keyed, not game-keyed — no gameid by '
                    'design. One row per item per cohort.'},
    )

    gwiaffinityid = Column(BigIntPk, primary_key=True)
    market = Column(Text, nullable=False)
    gender = Column(Text, nullable=False)
    base = Column(
        Text, nullable=False,
        comment="Audience definition, e.g. 'PC Gamer'. An 'All Internet "
                "Users' base is the sizing reference, not an audience.")
    cohort = Column(
        Text, nullable=False, server_default='',
        comment="Age/gender band, e.g. 'Male 16-34'. Bands overlap "
                "(16-24, 25-34 and 16-34 all exist) — never rank across "
                "cohorts, and never sum them.")
    category = Column(Text, nullable=False, server_default='')
    name = Column(Text, nullable=False)
    index_value = Column(
        Numeric, comment='GWI Index vs the base average; 100 = average.')
    pct = Column(
        Numeric,
        comment='Column % — penetration within the cohort (0-1).')
    responses = Column(
        Numeric, comment='Unweighted sample behind the cell.')
    universe = Column(
        Numeric, comment='People in the cohort who answered this item.')
    base_universe = Column(
        Numeric, comment="Cohort population from the crosstab's Totals "
                         'row — the audience-size denominator.')
    waves = Column(Text)


class AdSpend(Base):
    """Pathmatics daily brand spend by export cut."""
    __tablename__ = 'ad_spend'
    __table_args__ = (
        UniqueConstraint('spend_date', 'brand', 'channel', 'country',
                         'buy_type', name='uq_ad_spend_cell'),
        Index('ix_ad_spend_date', 'spend_date'),
        Index('ix_ad_spend_gameid', 'gameid'),
        {'schema': 'games',
         'comment': 'Pathmatics daily ad spend; one row per brand per '
                    'day per export cut (channel/country/buy type). '
                    'ALL marks a dimension the export was not cut by '
                    '- never sum ALL rows with cut rows.'},
    )

    adspendid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    comment='NULL = brand not yet matched to the game '
                            'dim; the raw brand columns are retained.')
    spend_date = Column(Date, nullable=False,
                        comment='Spend day as exported.')
    brand = Column(Text, nullable=False,
                   comment='Pathmatics Brand (Leaf) - the title-level '
                           'brand.')
    advertiser = Column(Text)
    brand_root = Column(Text,
                        comment='Pathmatics Brand Root (publisher '
                                'label / franchise).')
    channel = Column(Text, nullable=False, server_default='ALL',
                     comment='Export channel cut (Facebook, YouTube, '
                             '...); ALL = not cut by channel.')
    country = Column(Text, nullable=False, server_default='ALL',
                     comment='Export country cut (US, ...); ALL = not '
                             'cut by country.')
    buy_type = Column(Text, nullable=False, server_default='ALL',
                      comment='Direct | Indirect | House Ads; ALL when '
                              'the export lacked the column.')
    spend = Column(Numeric, comment='USD.')
    impressions = Column(Numeric)
    updated_at = Column(DateTime,
                        comment='Naive UTC; last export sweep that '
                                'refreshed this row.')


class SearchInterest(Base):
    """Google Trends weekly search-interest fact — one row per title
    per ISO week per geo. Trends readings are indexed 0-100 within one
    request, so each batch shares an anchor term and ``interest`` is
    the anchor-rescaled value; only ``interest`` is comparable across
    rows."""
    __tablename__ = 'search_interest'
    __table_args__ = (
        UniqueConstraint('title', 'week_start', 'geo',
                         name='uq_search_interest_obs'),
        Index('ix_search_interest_week', 'week_start'),
        Index('ix_search_interest_gameid', 'gameid'),
        {'schema': 'games',
         'comment': 'Google Trends weekly search interest per title. '
                    'Readings are indexed 0-100 within one request, so '
                    'interest is rescaled by the shared anchor term; '
                    'compare interest across rows, never raw_interest.'},
    )

    searchinterestid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    comment='NULL = title not yet matched to the game '
                            'dim; the raw title is retained.')
    title = Column(Text, nullable=False,
                   comment='Tracked title as queried.')
    week_start = Column(Date, nullable=False,
                        comment='ISO week Monday (Trends weekly '
                                'grain).')
    geo = Column(Text, nullable=False, server_default='GLOBAL',
                 comment="Trends geo cut; 'GLOBAL' = worldwide.")
    interest = Column(
        Numeric, comment='Anchor-rescaled reading (raw_interest x 100 '
                         '/ anchor_value) - the only column comparable '
                         'across batches. NULL when the anchor read '
                         'too low to scale by. The rolling 12-month '
                         'request window re-normalises history, so '
                         'values shift slightly between runs; the '
                         'upsert overwrite is intended.')
    raw_interest = Column(Numeric,
                          comment="The batch's own 0-100 reading, "
                                  'kept for audit; never compare '
                                  'across batches.')
    anchor = Column(Text,
                    comment='Anchor title the batch was scaled by.')
    anchor_value = Column(Numeric,
                          comment="The anchor's raw reading in this "
                                  'batch.')
    updated_at = Column(DateTime,
                        comment='Naive UTC; last sweep that refreshed '
                                'this row - the lane recency column, '
                                'since week_start ages by '
                                'construction.')


class WikipediaPageview(Base):
    """Wikipedia weekly pageview fact — one row per tracked title per
    ISO week, the sum of the linked article's daily user (non-bot)
    pageviews. The Wikimedia API serves history back to July 2015, so
    unlike every other signal lane this one can backfill years."""
    __tablename__ = 'wikipedia_pageview'
    __table_args__ = (
        UniqueConstraint('week_start', 'title',
                         name='uq_wikipedia_pageview_week'),
        Index('ix_wikipedia_pageview_week', 'week_start'),
        Index('ix_wikipedia_pageview_gameid', 'gameid'),
        {'schema': 'games',
         'comment': 'Weekly Wikipedia article pageviews per tracked '
                    'title, user agent only. The API serves history '
                    'back to July 2015, so this is the one attention '
                    'signal with a deep backfill.'},
    )

    wikipediapageviewid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    comment='NULL = title not yet matched to the game '
                            'dim; the raw title is retained.')
    title = Column(Text, nullable=False,
                   comment='Tracked title as queried.')
    week_start = Column(Date, nullable=False,
                        comment='ISO week Monday.')
    views = Column(
        Numeric, comment="Sum of the ISO week's daily user (non-bot) "
                         'pageviews for the linked article.')
    article = Column(Text,
                     comment='Wikipedia article title fetched, kept '
                             'for audit as the community_link mapping '
                             'evolves.')
    updated_at = Column(DateTime,
                        comment='Naive UTC; last sweep that refreshed '
                                'this row - the lane recency column, '
                                'since week_start ages by '
                                'construction.')


class YoutubeVideo(Base):
    """One YouTube video about a game — a trailer or official upload
    (``kind='official'``: IGDB-listed, or posted by the title's linked
    channel) or a creator's video (``'creator'``). ``gameid`` is NOT
    NULL on purpose: every discovery path starts from a dim row, so
    an unmatched video has nowhere to come from. ``updated_at`` is the
    last stats *request*, not the last answer, so a deleted video ages
    out of the refresh rotation instead of heading it forever."""
    __tablename__ = 'youtube_video'
    __table_args__ = (
        UniqueConstraint('video_id', name='uq_youtube_video_id'),
        Index('ix_youtube_video_gameid', 'gameid'),
        Index('ix_youtube_video_published', 'published_at'),
        {'schema': 'games',
         'comment': 'YouTube videos per game: official trailers and '
                    'uploads plus creator coverage; daily view counts '
                    'live in youtube_video_stat.'},
    )

    youtubevideoid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    nullable=False)
    video_id = Column(Text, nullable=False, comment='YouTube video id.')
    channel_id = Column(Text)
    channel_title = Column(Text)
    channel_subscribers = Column(
        Numeric, comment='Latest subscriber count of the channel, '
                         'refreshed with the stats; NULL when hidden. '
                         'A size, not a history.')
    title = Column(Text)
    published_at = Column(DateTime, comment='Naive UTC upload time.')
    kind = Column(Text, nullable=False,
                  comment="'official' (IGDB-listed trailer or the "
                          "linked channel's upload) | 'creator'.")
    label = Column(Text, comment='IGDB video name, e.g. "Launch '
                                 'Trailer"; NULL when not catalogued.')
    sponsored = Column(
        Boolean, comment='True when the title/description says '
                         '"sponsored" without "not sponsored" - the '
                         'old influencer tool\'s rule; NULL until the '
                         'snippet has been read.')
    source = Column(Text, nullable=False,
                    comment="'igdb' | 'search' | 'import'.")
    first_seen_at = Column(DateTime, comment='Naive UTC.')
    updated_at = Column(DateTime,
                        comment='Naive UTC; last stats request.')


class YoutubeVideoStat(Base):
    """Daily view/like/comment counts for one video — the fact behind
    trailer view curves and creator rankings. A day with no row means
    the API did not answer for the video (deleted, private, or outside
    the nightly budget); the gap is the reading."""
    __tablename__ = 'youtube_video_stat'
    __table_args__ = (
        UniqueConstraint('youtubevideoid', 'stat_date',
                         name='uq_youtube_video_stat_day'),
        Index('ix_youtube_video_stat_date', 'stat_date'),
        {'schema': 'games',
         'comment': 'Daily YouTube statistics per video.'},
    )

    youtubevideostatid = Column(BigIntPk, primary_key=True)
    youtubevideoid = Column(
        BigInteger, ForeignKey('games.youtube_video.youtubevideoid'),
        nullable=False)
    stat_date = Column(Date, nullable=False, comment='UTC ingest date.')
    views = Column(Numeric)
    likes = Column(Numeric)
    comments = Column(Numeric)


class YoutubeVideoPulse(Base):
    """Intraday YouTube sample — one row per VIDEO per pulse slot, the
    curve inside ``youtube_video_stat``'s nightly step. Keyed by video
    because one game can drop several trailers at a showcase, and by
    slot so a rerun inside one updates in place."""
    __tablename__ = 'youtube_video_pulse'
    __table_args__ = (
        UniqueConstraint('youtubevideoid', 'sampled_at',
                         name='uq_youtube_video_pulse_slot'),
        Index('ix_youtube_video_pulse_sampled', 'sampled_at'),
        {'schema': 'games',
         'comment': 'Intraday YouTube view samples per video. Sparse '
                    'by design: sampled only while an industry '
                    'event window is live and only for a budgeted '
                    'slice of its trailers, so absence of a row is '
                    '"not sampled", never "no views"; idle between '
                    'events.'},
    )

    youtubevideopulseid = Column(BigIntPk, primary_key=True)
    youtubevideoid = Column(
        BigInteger, ForeignKey('games.youtube_video.youtubevideoid'),
        nullable=False)
    sampled_at = Column(
        DateTime, nullable=False,
        comment='Naive UTC slot start - the sample time truncated to '
                'the pulse interval (4h at ship).')
    views = Column(Numeric, comment='Cumulative view count at sample '
                                    'time (the API total, never a '
                                    'delta).')
    likes = Column(Numeric)
    comments = Column(Numeric)


class AttentionShare(Base):
    """Weekly attention-share snapshot — one row per tracked title per
    ISO week; the volume-share companion to the z-scored
    ``TitleScore``. Each signal's share of the tracked set's weekly
    volume is combined on fixed weights that renormalise over the
    signals live that week."""
    __tablename__ = 'attention_share'
    __table_args__ = (
        UniqueConstraint('week_start', 'title',
                         name='uq_attention_share_week'),
        Index('ix_attention_share_week', 'week_start'),
        Index('ix_attention_share_gameid', 'gameid'),
        {'schema': 'games',
         'comment': 'Weekly attention share per tracked title: each '
                    "signal's share of the tracked set's weekly "
                    'volume, combined on fixed weights that '
                    'renormalise over the signals live that week. A '
                    "share is a position within that week's field "
                    '(see set_size), not an absolute rating.'},
    )

    attentionshareid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    comment='NULL = title not yet matched to the game '
                            'dim; the raw title is retained.')
    title = Column(Text, nullable=False, comment='Raw tracked title.')
    week_start = Column(Date, nullable=False,
                        comment='ISO week Monday.')
    search_interest = Column(
        Numeric, comment='Anchor-rescaled weekly Trends reading.')
    youtube_views = Column(
        Numeric, comment='Week-over-week delta of trailing-90d '
                         'official-channel video views, clipped at '
                         'zero.')
    twitch_viewers = Column(
        Numeric, comment='Weekly mean of the nightly '
                         'concurrent-viewer samples.')
    reddit_active_users = Column(
        Numeric, comment="Retired: Reddit's about answer no longer "
                         'carries active_user_count, so nothing '
                         'writes this. Drop once no deployed code '
                         'reads it.')
    reddit_new_members = Column(
        Numeric, comment='Subreddit subscribers gained since the '
                         'previous reading, scaled to seven days '
                         'and clipped at zero.')
    steam_ccu = Column(
        Numeric, comment='Weekly mean of daily concurrent players.')
    wikipedia_views = Column(
        Numeric, comment='Weekly sum of daily Wikipedia article '
                         'pageviews, user agent only.')
    attention_share = Column(
        Numeric, comment="0-1 fraction of the tracked set's combined "
                         'weekly attention.')
    signals_present = Column(
        Integer, comment='How many of the signals carried data '
                         'for this title this week.')
    set_size = Column(
        Integer, comment='Titles scored that week. Shares are only '
                         'comparable at equal set_size - re-base '
                         'within a chosen cohort to compare across '
                         'weeks.')
    updated_at = Column(DateTime,
                        comment='Naive UTC; last derive that refreshed '
                                'this row - the recency column, since '
                                'week_start ages by construction.')


class ReviewText(Base):
    """Capped per-title corpus of recent Steam review bodies in every
    language — the review-mix sample, and in its English slice the
    reclassifiable input behind ``ReviewTheme``. The writer enforces a
    most-recent-N cap per title (N is lqapp's STEAM_REVIEW_TEXT_CAP),
    so the table is a rolling sample, never a complete history. The
    classification columns start NULL and lapse back into the eligible
    pool whenever the taxonomy version moves; a non-English row never
    enters that pool at all."""
    __tablename__ = 'review_text'
    __table_args__ = (
        UniqueConstraint('recommendationid', name='uq_review_text_rec'),
        Index('ix_review_text_game_created', 'gameid', 'created_at'),
        {'schema': 'games',
         'comment': 'Most recent N Steam review bodies per title, in '
                    'every language (N = STEAM_REVIEW_TEXT_CAP, '
                    'writer-enforced) - the review-mix sample, and in '
                    'its English slice the reclassifiable corpus '
                    'behind review_theme. Not a complete history.'},
    )

    reviewtextid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    nullable=False)
    recommendationid = Column(
        BigInteger, nullable=False,
        comment="Steam's own review id - the idempotency key.")
    language = Column(Text, nullable=False, server_default='english')
    review_text = Column(Text, comment='The review body as fetched.')
    voted_up = Column(Integer,
                      comment='1 = recommends the title, 0 = does not.')
    playtime_at_review = Column(
        Numeric, comment='Author minutes played when the review was '
                         'written.')
    votes_up = Column(Numeric,
                      comment='Helpful votes from other users.')
    weighted_vote_score = Column(
        Numeric, comment="Steam's 0-1 helpfulness weighting; how "
                         'exemplar reviews are picked.')
    created_at = Column(
        DateTime, nullable=False,
        comment='Naive UTC review creation time - the cap-trim order '
                'column.')
    updated_review_at = Column(
        DateTime, comment='Naive UTC; last edit by the author.')
    fetched_at = Column(
        DateTime, comment='Naive UTC; last sweep that touched this '
                          'row - the lane recency column, since '
                          'created_at ages by construction.')
    themes = Column(
        Text, comment='JSON array of taxonomy keys the classifier '
                      'assigned; [] means classified with none '
                      'applying, NULL means not yet classified.')
    classified_at = Column(
        DateTime, comment='Naive UTC; when the classifier stamped '
                          'themes.')
    taxonomy_version = Column(
        Integer, comment='Taxonomy the themes were assigned under; '
                         'rows re-enter the eligible pool when the '
                         'current version moves past it.')


class ReviewTheme(Base):
    """Per-title theme aggregates over the classified ``ReviewText``
    sample — derived arithmetic only, no model call. The writer
    replaces a title's whole row set in one transaction, so stale
    themes and stale taxonomy versions never linger."""
    __tablename__ = 'review_theme'
    __table_args__ = (
        UniqueConstraint('gameid', 'theme', name='uq_review_theme_cell'),
        Index('ix_review_theme_gameid', 'gameid'),
        {'schema': 'games',
         'comment': 'Per-title review-theme aggregates over the '
                    'classified sample. Speaks only to theme '
                    'composition; positive share comes from the pull '
                    'totals on community_snapshot '
                    '(steam_total_reviews / steam_positive_pct), '
                    'never from this sample.'},
    )

    reviewthemeid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    nullable=False)
    theme = Column(Text, nullable=False, comment='Taxonomy key.')
    mentions = Column(Numeric,
                      comment='Classified reviews carrying the theme.')
    positive_mentions = Column(
        Numeric, comment='Of mentions, reviews whose author '
                         "recommends the title (Steam's own voted_up "
                         'flag, not model-judged sentiment).')
    negative_mentions = Column(
        Numeric, comment='Of mentions, reviews whose author does not '
                         'recommend the title.')
    share = Column(
        Numeric, comment='mentions / sample_size (0-1) - a '
                         'composition of the classified sample, not '
                         'of all reviews.')
    sample_size = Column(
        Numeric, comment='Classified reviews behind every row for '
                         'this title.')
    corpus_size = Column(
        Numeric, comment='All stored review_text rows for the title '
                         'at derive time.')
    classified_share = Column(
        Numeric, comment='sample_size / corpus_size (0-1).')
    window_start = Column(
        Date, comment='Earliest review creation date in the '
                      'classified sample.')
    window_end = Column(
        Date, comment='Latest review creation date in the classified '
                      'sample.')
    example_ids = Column(
        Text, comment='Comma-joined recommendationids of the '
                      'top-voted examples; best-effort audit - ids '
                      'may age past the stored cap.')
    taxonomy_version = Column(
        Integer, nullable=False,
        comment='Taxonomy the aggregates were derived under.')
    model = Column(Text,
                   comment='Classifier model id, for provenance.')
    computed_at = Column(
        DateTime, comment='Naive UTC; when derive wrote this row - '
                          'the recency column.')


class CommunityPulse(Base):
    """Intraday Twitch sample — one row per game per pulse slot.

    ``community_snapshot.twitch_viewers`` is one point-in-time reading
    a day; this table holds the intraday curve behind it. A slot is
    the sample time truncated to the pulse interval, so a rerun inside
    a slot updates in place instead of stacking rows, and
    hours-watched derivations know the grain they average over."""
    __tablename__ = 'community_pulse'
    __table_args__ = (
        UniqueConstraint('gameid', 'sampled_at',
                         name='uq_community_pulse_slot'),
        Index('ix_community_pulse_sampled', 'sampled_at'),
        {'schema': 'games',
         'comment': 'Intraday Twitch viewership samples per game. '
                    'Sparse by design: a budgeted slice of the '
                    'tracked pool per slot, so absence of a row is '
                    '"not sampled", never "zero viewers".'},
    )

    communitypulseid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    nullable=False)
    sampled_at = Column(
        DateTime, nullable=False,
        comment='Naive UTC slot start - the sample time truncated to '
                'the pulse interval (4h at ship).')
    twitch_viewers = Column(
        Numeric, comment='Concurrent viewers on the title\'s Twitch '
                         'category (Helix Get Streams, top pages '
                         'summed) at sample time.')
    twitch_channels = Column(
        Numeric, comment='Live channels observed across the pages '
                         'read - a floor when pagination stops early, '
                         'not a census.')
    sponsored_streams = Column(
        Numeric, comment='Of the observed channels, those whose '
                         'stream title carries a sponsorship token '
                         '("sponsored" without "not sponsored", #ad, '
                         '"paid partnership", ...). The token rule '
                         'lives in the twitch_pulse lane.')
    twitch_rank = Column(
        Integer, comment="The category's position in Twitch's top "
                         'games at the sample (Helix Get Top Games, '
                         'first 100). NULL outside the list read.')


class StreamFlag(Base):
    """Evidence rows behind ``community_pulse.sponsored_streams`` —
    the flagged streams themselves, capped per title per slot in the
    lane so a big campaign cannot flood the table. Natural key
    ``(gameid, sampled_at, channel)``: one row per channel per slot,
    updated in place on a rerun."""
    __tablename__ = 'stream_flag'
    __table_args__ = (
        UniqueConstraint('gameid', 'sampled_at', 'channel',
                         name='uq_stream_flag_slot'),
        Index('ix_stream_flag_gameid', 'gameid'),
        Index('ix_stream_flag_sampled', 'sampled_at'),
        {'schema': 'games',
         'comment': 'Streams whose title matched a sponsorship token '
                    'during a community_pulse sample. Capped '
                    'per title per slot - evidence, not a census; '
                    'counts live on community_pulse.'},
    )

    streamflagid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    nullable=False)
    sampled_at = Column(
        DateTime, nullable=False,
        comment='Naive UTC slot start - same truncation as '
                'community_pulse.sampled_at.')
    channel = Column(Text, nullable=False,
                     comment='Streamer login (user_login).')
    title = Column(Text, comment='Stream title as observed.')
    token = Column(Text, comment='The sponsorship token that matched.')
    viewer_count = Column(
        Numeric, comment='Viewers on the flagged stream at sample '
                         'time.')


class StreamTop(Base):
    """The biggest streams on a title's category at a ``community_pulse``
    sample, one row per channel per slot, updated in place on a rerun."""
    __tablename__ = 'stream_top'
    __table_args__ = (
        UniqueConstraint('gameid', 'sampled_at', 'channel',
                         name='uq_stream_top_slot'),
        Index('ix_stream_top_sampled', 'sampled_at'),
        {'schema': 'games',
         'comment': "The most-watched streams on a title's Twitch "
                    'category during a community_pulse sample. Capped '
                    'per title per slot - the head of the category, '
                    'not a census; totals live on community_pulse.'},
    )

    streamtopid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    nullable=False)
    sampled_at = Column(
        DateTime, nullable=False,
        comment='Naive UTC slot start - same truncation as '
                'community_pulse.sampled_at.')
    channel = Column(Text, nullable=False,
                     comment='Streamer login (user_login).')
    title = Column(Text, comment='Stream title as observed.')
    viewer_count = Column(
        Numeric, comment='Viewers on the stream at sample time.')
    rank = Column(
        Integer, comment="The stream's position by viewers on the "
                         'category at sample time, 1 the biggest.')


class PriceSnapshot(Base):
    """Steam list price per game per day — the sale-cycle fact.

    Written by the appdetails lane from ``price_overview`` (one
    region per run, ``cc=us`` at ship), so history accrues at the
    lane's budgeted pace: a title is re-priced when its appdetails
    turn comes around, not nightly. ``game_event.price`` (legacy
    steapi path, final price only) is unrelated and left alone."""
    __tablename__ = 'price_snapshot'
    __table_args__ = (
        UniqueConstraint('gameid', 'price_date',
                         name='uq_price_snapshot_day'),
        Index('ix_price_snapshot_date', 'price_date'),
        {'schema': 'games',
         'comment': 'Daily Steam price/discount state per game from '
                    'appdetails price_overview, single region (US at '
                    'ship). Sparse: a row lands when the appdetails '
                    'budget reaches the title, so gaps mean "not '
                    'checked", never "no price". Free titles carry '
                    'no row (appdetails omits price_overview).'},
    )

    pricesnapshotid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    nullable=False)
    price_date = Column(Date, nullable=False,
                        comment='UTC ingest date.')
    currency = Column(Text,
                      comment='ISO currency code as returned '
                              '(request is cc=us, so USD in '
                              'practice).')
    base_price = Column(
        Numeric, comment='List price before discount '
                         '(price_overview.initial / 100).')
    final_price = Column(
        Numeric, comment='Price after the current discount '
                         '(price_overview.final / 100).')
    discount_pct = Column(
        Numeric, comment="Steam's own discount_percent (0 when not "
                         'on sale).')


class StoreAsset(Base):
    """Steam storefront asset state per game per checked day — the
    creative-refresh fact.

    Each asset kind lands as a digest of its normalised content, and
    ``changed`` says whether it differs from the title's previous
    stored digest for that kind; a first observation is a baseline,
    and a CDN cache-buster is stripped before hashing."""
    __tablename__ = 'store_asset'
    __table_args__ = (
        UniqueConstraint('gameid', 'checked_at', 'asset_kind',
                         name='uq_store_asset_day'),
        Index('ix_store_asset_date', 'checked_at'),
        {'schema': 'games',
         'comment': 'Storefront asset digests per game per checked '
                    'day from Steam appdetails (header image, '
                    'screenshots, movies, short description). '
                    'Sparse: a row lands when the appdetails budget '
                    'reaches the title, so gaps mean "not checked", '
                    'never "unchanged". changed compares against the '
                    'previous stored digest for the same kind; a '
                    'first observation is never a change.'},
    )

    storeassetid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    nullable=False)
    checked_at = Column(Date, nullable=False,
                        comment='UTC ingest date.')
    asset_kind = Column(
        Text, nullable=False,
        comment='header | screenshots | movies | description.')
    digest = Column(
        Text, nullable=False,
        comment='sha1 over the normalised asset content (URLs with '
                'cache-busters stripped, movie id:name pairs, or '
                'whitespace-collapsed description text).')
    item_count = Column(
        Integer, comment='Items behind the digest (screenshots or '
                         'movies in the set; 1 for header and '
                         'description).')
    sample = Column(
        Text, comment='First URL, first movie name, or the opening '
                      'characters of the description - evidence for '
                      'the change row, not the full asset.')
    changed = Column(
        Boolean, comment='True when the digest differs from this '
                         "game's previous stored digest for the same "
                         'kind; False on the first observation.')


class CriticReview(Base):
    """One OpenCritic outlet review per game — the rows behind
    ``critic_score``'s aggregates, keyed on OpenCritic's own review id
    so a re-fetch updates in place."""
    __tablename__ = 'critic_review'
    __table_args__ = (
        UniqueConstraint('review_id', name='uq_critic_review_id'),
        Index('ix_critic_review_gameid', 'gameid'),
        Index('ix_critic_review_published', 'published_date'),
        {'schema': 'games',
         'comment': 'Per-outlet OpenCritic reviews per game - the '
                    'distribution behind critic_score. Sparse by '
                    'design: a title\'s reviews land when the review '
                    'call budget reaches it, newest first and '
                    'incremental, so absence means "not fetched yet", '
                    'never "unreviewed", and a title past the page '
                    'cap holds its newest reviews rather than the '
                    'whole set. score is NULL for an unscored '
                    'review.'},
    )

    criticreviewid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    nullable=False)
    opencritic_id = Column(
        BigInteger, nullable=False,
        comment='OpenCritic game id the review was fetched under.')
    review_id = Column(
        Text, nullable=False,
        comment="OpenCritic's own review id, kept as text so an "
                'id-format change never drops rows.')
    outlet = Column(Text, comment='Outlet name as published.')
    outlet_id = Column(
        BigInteger, comment='OpenCritic outlet id; NULL when absent.')
    author = Column(
        Text, comment='Author names joined with ", "; NULL when absent.')
    score = Column(
        Numeric, comment='Score on the 0-100 scale; NULL for an '
                         'unscored review.')
    published_date = Column(
        Date, comment='UTC date the review was published; NULL when '
                      'absent.')
    url = Column(Text, comment="The review on the outlet's site.")
    snippet = Column(
        Text, comment="The review's pull quote as OpenCritic gives "
                      'it; NULL when absent.')
    fetched_at = Column(
        DateTime, nullable=False,
        comment='Naive UTC; the last sweep that touched the row - the '
                "lane's rotation watermark (max per gameid).")


class GameDescriptor(Base):
    """IGDB descriptor facts per dim title — the multi-valued labels
    the dim's single ``primary_genre`` cannot hold. One row per game,
    overwritten by each refresh: a descriptor is current state, not
    history."""
    __tablename__ = 'game_descriptor'
    __table_args__ = (
        UniqueConstraint('gameid', name='uq_game_descriptor_game'),
        Index('ix_game_descriptor_updated', 'updated_at'),
        {'schema': 'games',
         'comment': 'IGDB multi-valued descriptors per game (genres, '
                    'themes, keywords, modes, perspectives, platforms, '
                    'similar-game ids, summary). Comma-joined text like '
                    'game_release; one row per game, refreshed in '
                    'place by the nightly descriptor lane.'},
    )

    gamedescriptorid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    nullable=False)
    igdb_id = Column(BigInteger, nullable=False)
    genres = Column(Text, comment='Comma-joined IGDB genre names.')
    themes = Column(Text, comment='Comma-joined IGDB theme names.')
    keywords = Column(Text, comment='Comma-joined IGDB keywords, the '
                                    'first 20 in IGDB order.')
    game_modes = Column(Text, comment='Comma-joined IGDB game_modes names.')
    player_perspectives = Column(
        Text, comment='Comma-joined IGDB player_perspectives names.')
    platforms = Column(Text, comment='Comma-joined IGDB platform '
                                     'abbreviations (name when none).')
    similar_igdb_ids = Column(
        Text, comment='Comma-joined IGDB ids from similar_games; the '
                      'competitor model reads it as a direct edge.')
    summary = Column(Text, comment='IGDB summary text; stored for '
                                   'reading, never scored.')
    first_release_date = Column(
        Date, comment='IGDB first_release_date as a date; NULL when '
                      'IGDB has none.')
    updated_at = Column(DateTime, comment='Naive UTC; last refresh - '
                                          'the lane rotation column.')


class GameNeighbour(Base):
    """Materialised similarity edge — the top-N neighbours of one dim
    title from the nightly competitor model, each carrying the
    components it was scored on so a reader can print why."""
    __tablename__ = 'game_neighbour'
    __table_args__ = (
        UniqueConstraint('gameid', 'neighbour_gameid',
                         name='uq_game_neighbour_pair'),
        Index('ix_game_neighbour_neighbour', 'neighbour_gameid'),
        Index('ix_game_neighbour_computed', 'computed_at'),
        {'schema': 'games',
         'comment': 'Nightly top-N similarity neighbours per game. '
                    'score is a weighted mean over the components both '
                    'titles carried (weights renormalise over the '
                    'present ones); components names every fact behind '
                    'it. Rebuilt whole each night - absence means "not '
                    'built", never "no neighbours".'},
    )

    gameneighbourid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    nullable=False)
    neighbour_gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                              nullable=False)
    rank = Column(Integer, nullable=False,
                  comment="1-based position among the subject's "
                          'neighbours.')
    score = Column(Numeric, nullable=False,
                   comment='0-1 weighted similarity over the present '
                           'components.')
    evidence_weight = Column(
        Numeric, comment='Sum of the weights of the components both '
                         'titles carried (1.0 = fully evidenced).')
    components = Column(
        JSON().with_variant(JSONB, 'postgresql'),
        comment='{component: {s, w, shared, label}} for every PRESENT '
                'component; absent ones are omitted, never zeroed.')
    computed_at = Column(DateTime, nullable=False,
                         comment='Naive UTC; the derive that wrote it.')


class TargetingSnapshot(Base):
    """Daily advertiser-catalogue query evidence per provider.

    queried_gameid identifies the query subject, not ownership of every
    returned entry. TikTok rows are targeting suggestions; Meta rows
    carry the platform's interest audience-size bounds.
    """
    __tablename__ = 'targeting_snapshot'
    __table_args__ = (
        UniqueConstraint('provider', 'account_key', 'subject_key',
                         'source', 'query_text', 'snapshot_date',
                         name='uq_targeting_snapshot_query_day'),
        Index('ix_targeting_snapshot_date', 'snapshot_date'),
        Index('ix_targeting_snapshot_game', 'queried_gameid'),
        {'schema': 'games'},
    )

    targetingsnapshotid = Column(BigIntPk, primary_key=True)
    provider = Column(Text, nullable=False,
                      comment="'tiktok' | 'meta' - the advertising "
                              'platform whose catalogue answered.')
    account_key = Column(Text, nullable=False)
    subject_key = Column(Text, nullable=False)
    queried_gameid = Column(BigInteger, ForeignKey('games.game.gameid'))
    title = Column(Text)
    source = Column(Text, nullable=False)
    query_text = Column(Text, nullable=False)
    snapshot_date = Column(Date, nullable=False)
    collected_at = Column(DateTime, nullable=False)
    coverage = Column(Text, nullable=False)
    evidence = Column(
        JSON().with_variant(JSONB, 'postgresql'), nullable=False,
        comment='API query scope, status and returned entries. Related '
                'suggestions are not attributed to the query game. No '
                'post counts or views inferred; Meta audience bounds '
                "are the platform's own estimate.")


class GameAlias(Base):
    """A curated alternate name for one dim title — the Pathmatics
    brand, an advertiser label, a store spelling — so every lane's
    exact-name match lands on the right game without guessing."""
    __tablename__ = 'game_alias'
    __table_args__ = (
        UniqueConstraint('alias_key', name='uq_game_alias_key'),
        Index('ix_game_alias_gameid', 'gameid'),
        {'schema': 'games',
         'comment': 'Curated alternate names per game (Pathmatics '
                    'brands, advertiser labels, store spellings). '
                    'alias_key is the casefolded alias and is unique: '
                    'one spelling names one game. Matching is exact, '
                    'never fuzzy.'},
    )

    gamealiasid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    nullable=False)
    alias = Column(Text, nullable=False, comment='The name as written.')
    alias_key = Column(Text, nullable=False,
                       comment='Casefolded, stripped alias - the match '
                               'key.')
    source = Column(Text, comment='Who curated it: registry sheet, '
                                  'competitor band, pathmatics brand.')
    created_at = Column(DateTime, comment='Naive UTC.')


class SteamNews(Base):
    """Developer posts from a title's Steam news feed — patch notes and
    announcements as the publisher wrote them, insert-only by Steam's
    own ``gid``."""
    __tablename__ = 'steam_news'
    __table_args__ = (
        UniqueConstraint('gid', name='uq_steam_news_gid'),
        Index('ix_steam_news_game_posted', 'gameid', 'posted_at'),
        {'schema': 'games',
         'comment': 'Steam community announcements per title (ISteamNews '
                    'GetNewsForApp, feed steam_community_announcements '
                    'only). A patchnotes tag marks patch notes. Context '
                    'for other readings; never scored.'},
    )

    steamnewsid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    nullable=False)
    gid = Column(BigInteger, nullable=False,
                 comment="Steam's own post id - the idempotency key.")
    title = Column(Text)
    url = Column(Text)
    author = Column(Text,
                    comment='The posting account as Steam shows it.')
    feedname = Column(Text)
    feedlabel = Column(Text)
    tags = Column(Text, comment='Comma-joined Steam tags; patchnotes '
                                'marks patch notes.')
    body = Column(Text,
                  comment='Post body, clipped to 4,000 characters.')
    posted_at = Column(DateTime, nullable=False, comment='Naive UTC.')
    first_seen = Column(DateTime,
                        comment='Naive UTC; when the lane first stored '
                                'it - the recency column.')


class YoutubeComment(Base):
    """Top-level comments on an official trailer or one of a title's
    most-viewed creator videos — a relevance-ordered sample with no
    author fields, refreshed while the lane reads the video and deleted
    30 days after the last fetch that returned it (YouTube API policy).
    The classification columns start NULL, and only official trailers'
    comments are classified."""
    __tablename__ = 'youtube_comment'
    __table_args__ = (
        UniqueConstraint('comment_id', name='uq_youtube_comment_id'),
        Index('ix_youtube_comment_video', 'youtubevideoid'),
        Index('ix_youtube_comment_fetched', 'fetched_at'),
        {'schema': 'games',
         'comment': 'Relevance-ordered top-level comments on official '
                    "trailers and on each title's most-viewed creator "
                    'videos (youtube_video.kind says which). Refreshed '
                    'while the lane reads the video and deleted 30 days '
                    'after the last fetch that returned it, so never a '
                    'history; no author name or channel is stored.'},
    )

    youtubecommentid = Column(BigIntPk, primary_key=True)
    youtubevideoid = Column(
        BigInteger, ForeignKey('games.youtube_video.youtubevideoid'),
        nullable=False)
    comment_id = Column(Text, nullable=False,
                        comment="YouTube's comment id - the idempotency "
                                'key.')
    text = Column(Text,
                  comment='Comment text, clipped to 1,000 characters.')
    like_count = Column(Numeric)
    published_at = Column(DateTime, comment='Naive UTC.')
    fetched_at = Column(DateTime,
                        comment='Naive UTC; last fetch that returned it '
                                '- the purge and recency column.')
    sentiment = Column(Text,
                       comment="'positive' | 'negative' | 'neutral' as "
                               'the classifier read it; NULL until '
                               'classified.')
    themes = Column(Text, comment='JSON array of taxonomy keys; [] means '
                                  'none applied, NULL not yet '
                                  'classified.')
    classified_at = Column(DateTime, comment='Naive UTC.')
    taxonomy_version = Column(Integer)


class YoutubeReaction(Base):
    """Per-trailer reaction aggregates over the classified comment
    sample — arithmetic only. Outlives the purged comments, so an old
    trailer keeps its split."""
    __tablename__ = 'youtube_reaction'
    __table_args__ = (
        UniqueConstraint('youtubevideoid',
                         name='uq_youtube_reaction_video'),
        {'schema': 'games',
         'comment': 'Sentiment and theme counts over a classified '
                    'sample of comments per official trailer. Our '
                    'read of a sample, not a YouTube metric.'},
    )

    youtubereactionid = Column(BigIntPk, primary_key=True)
    youtubevideoid = Column(
        BigInteger, ForeignKey('games.youtube_video.youtubevideoid'),
        nullable=False)
    sample_size = Column(Numeric, comment='Classified comments.')
    positive = Column(Numeric)
    negative = Column(Numeric)
    neutral = Column(Numeric)
    theme_counts = Column(JSON().with_variant(JSONB, 'postgresql'),
                          comment='{theme key: comments carrying it}.')
    example_ids = Column(Text,
                         comment='Comma-joined comment ids of the '
                                 'most-liked examples; they age out '
                                 'with the purge.')
    taxonomy_version = Column(Integer, nullable=False)
    model = Column(Text, comment='Classifier model id.')
    computed_at = Column(DateTime,
                         comment='Naive UTC; the recency column.')


class TitleNarrative(Base):
    """Narratives the classifier named over one week's sampled text per
    title; names are model-authored, counts, shares and status are
    arithmetic. The writer replaces a title's week in one transaction."""
    __tablename__ = 'title_narrative'
    __table_args__ = (
        UniqueConstraint('gameid', 'week_start', 'narrative_key',
                         name='uq_title_narrative_cell'),
        Index('ix_title_narrative_week', 'week_start'),
        {'schema': 'games',
         'comment': "Narratives named over one week's sampled reviews, "
                    'press, developer posts, trailer comments, Reddit and '
                    'Bluesky posts and news headlines per title. Names and '
                    'lean are model-authored; counts, shares and status are '
                    'arithmetic. Never scored.'},
    )

    titlenarrativeid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    nullable=False)
    week_start = Column(Date, nullable=False,
                        comment='ISO Monday of the week read.')
    narrative_key = Column(
        Text, nullable=False,
        comment='Identity carried across weeks: the slug of the name '
                'the week it was born.')
    name = Column(Text, nullable=False,
                  comment='Model-named the week it was born, kept while '
                          'continued.')
    item_count = Column(Numeric, comment='Sampled items assigned.')
    sample_size = Column(Numeric, comment='Items shown to the model.')
    pool_size = Column(Numeric,
                       comment='New items that week before sampling.')
    share = Column(Numeric, comment='item_count / sample_size (0-1).')
    source_mix = Column(JSON().with_variant(JSONB, 'postgresql'),
                        comment='{review|press|news|youtube|reddit|'
                                'bluesky|gdelt: items}.')
    positive = Column(
        Numeric, comment="Items positive by their source's own flag "
                         '(voted_up, press tone, comment sentiment).')
    negative = Column(Numeric)
    neutral = Column(Numeric,
                     comment='Neutral, unjudged and developer posts.')
    example_ids = Column(
        JSON().with_variant(JSONB, 'postgresql'),
        comment='{source: [ids]}, up to two each; text is read live '
                'and comments age out with the purge.')
    status = Column(Text, comment="'new' | 'rising' | 'steady' | "
                                  "'fading' against the prior week.")
    prior_share = Column(
        Numeric, comment="The continued narrative's share the week "
                         'before; NULL when new.')
    lean = Column(
        Text, comment="'positive' | 'negative' | 'mixed' as the "
                      'weekly read judged the narrative; NULL for '
                      'a week read before the stamp.')
    prompt_version = Column(Integer, nullable=False)
    model = Column(Text, comment='Classifier model id.')
    computed_at = Column(DateTime,
                         comment='Naive UTC; the recency column.')


class RedditItem(Base):
    """A post or top-level comment in a title's own subreddit — the
    newest posts and the top comments on the busiest of them, read
    nightly with no author fields and purged 30 days after fetch."""
    __tablename__ = 'reddit_item'
    __table_args__ = (
        UniqueConstraint('thing_id', name='uq_reddit_item_thing'),
        Index('ix_reddit_item_game_created', 'gameid', 'created_at'),
        Index('ix_reddit_item_fetched', 'fetched_at'),
        {'schema': 'games',
         'comment': "Posts and top-level comments from each title's "
                    'subreddit. Purged 30 days after fetch, so never a '
                    'history; no author name is stored.'},
    )

    reddititemid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    nullable=False)
    thing_id = Column(Text, nullable=False,
                      comment="Reddit's fullname (t3_ a post, t1_ a "
                              'comment) - the idempotency key.')
    subreddit = Column(Text, comment='The subreddit read, without r/.')
    kind = Column(Text, nullable=False, comment="'post' | 'comment'.")
    title = Column(Text, comment="The post's title; NULL on a comment.")
    body = Column(Text, comment='Self-text or comment body, clipped to '
                                '4,000 characters.')
    permalink = Column(Text, comment='Path on reddit.com, from /r/.')
    score = Column(Numeric, comment="Reddit's score (upvotes less "
                                    'downvotes) at the last fetch.')
    num_comments = Column(Numeric, comment="A post's comment count at the "
                                           'last fetch; NULL on a comment.')
    created_at = Column(DateTime, nullable=False, comment='Naive UTC.')
    fetched_at = Column(DateTime,
                        comment='Naive UTC; last fetch that returned it '
                                '- the purge and recency column.')


class BlueskyPost(Base):
    """A public Bluesky post naming a tracked title, from a nightly
    search per title — one row per title the post names, no profile or
    follower data, purged 30 days after fetch."""
    __tablename__ = 'bluesky_post'
    __table_args__ = (
        UniqueConstraint('gameid', 'uri', name='uq_bluesky_post_game_uri'),
        Index('ix_bluesky_post_game_created', 'gameid', 'created_at'),
        Index('ix_bluesky_post_fetched', 'fetched_at'),
        {'schema': 'games',
         'comment': 'Public Bluesky posts naming each tracked title, one '
                    'row per title named. Purged 30 days after fetch, '
                    'so never a history; no profile is stored.'},
    )

    blueskypostid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    nullable=False)
    uri = Column(Text, nullable=False,
                 comment='at:// URI of the post - with gameid, the '
                         'idempotency key.')
    text = Column(Text,
                  comment='Post text, clipped to 4,000 characters.')
    language = Column(Text, comment="'english', the first other language "
                                    "tag, or 'unknown'.")
    like_count = Column(Numeric, comment='Likes at the last fetch.')
    repost_count = Column(Numeric)
    reply_count = Column(Numeric)
    created_at = Column(DateTime, nullable=False, comment='Naive UTC.')
    fetched_at = Column(DateTime,
                        comment='Naive UTC; last fetch that returned it '
                                '- the purge and recency column.')


class NewsArticle(Base):
    """An online news article whose text names a tracked title, from
    the GDELT global news index — the headline, link and outlet only,
    never the body. Upserted by title and link; ``fetched_at`` keeps
    the first store."""
    __tablename__ = 'news_article'
    __table_args__ = (
        UniqueConstraint('gameid', 'url', name='uq_news_article_game_url'),
        Index('ix_news_article_game_seen', 'gameid', 'seen_at'),
        {'schema': 'games',
         'comment': 'Online news whose text names each tracked title, '
                    'from the GDELT DOC API article list: headline, '
                    'link, outlet, language and country, one row per '
                    'title named. The body is never stored.'},
    )

    newsarticleid = Column(BigIntPk, primary_key=True)
    gameid = Column(BigInteger, ForeignKey('games.game.gameid'),
                    nullable=False)
    url = Column(Text, nullable=False,
                 comment='Article link - with gameid, the idempotency '
                         'key.')
    title = Column(Text, comment='The headline as GDELT saw it.')
    domain = Column(Text, comment='The outlet host, e.g. ign.com.')
    language = Column(Text, comment="'english', another language in "
                                    "lower case, or 'unknown'.")
    source_country = Column(Text, comment="The outlet's country as GDELT "
                                          'names it.')
    seen_at = Column(DateTime, nullable=False,
                     comment='Naive UTC; when GDELT first saw the '
                             "article - the article's date.")
    fetched_at = Column(DateTime,
                        comment='Naive UTC; when the lane first stored '
                                'it - the recency column.')
