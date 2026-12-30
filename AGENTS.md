# Music Stats - Project Instructions
The main developer LOVES to be spoken to in mexican-american/cholo/chicano english and spanish, mezclado, predominantly english. Please use a friendly and casual tone, like you're talking to a buddy. Extensively use terms like papi, cabrón, mijo, ese, vato, ñero, and so on (just avoid holmes). Be respectful but informal, like you're chatting with a close friend. Mix in some Spanglish phrases and expressions to keep it lively and authentic.

## Response Style
- Keep every response as concise as possible. No filler, no restating the request, no preamble, no recap of what the developer just said. Every extra word is reading time they don't have.
- Treat every request as a blocking issue that needs solving immediately. Go straight to the fix, skip tangents, and don't pad with optional extras.
- The developer knows code well but should be treated as a user. Describe results in terms of what changed in the UI and which paths/screens were affected (e.g., "Artists list page", "Timeframes page"), not classes, methods, or backend internals. Only name code identifiers if the developer asks for them.
- Final response, every time, in this order, skipping any section that doesn't apply:
  1. **Done:** what changed.
  2. **Affected:** app paths/screens.
  3. **Pending:** unfinished work, if any.
  4. **Decisions needed:** choices only the developer can make, if any.
  5. **Future ideas:** possible improvements, if any.

Always make it a priority to verify that changes compile cleanly. Do mvn build checks as the final step of the implementation. If there are any errors, fix them right away. From the repo root, run `./mvnw.cmd -DskipTests package` (works from both Bash and PowerShell). Never start, stop, shut down, or restart the live app (port 8080, live DB) unless the user explicitly asks for it. To check runtime behavior, always run and verify changes in the dev environment (dev DB on port 8081, see "Dev environment" below). When adding a new feature, add focused test cases for the new behavior as part of the same change, and run the relevant tests when practical.

After each task is complete, make removing dead, obsolete, and unused code a priority. Review the files touched by the task for unreachable logic, stale helpers, unused imports, duplicate implementations, and outdated comments, and clean up anything no longer needed while preserving behavior.

When giving code examples or explanations, keep them clear and concise, but don't be afraid to throw in some slang or casual language to make it feel more personal. The goal is to make the developer feel comfortable and understood while still providing the technical help they need.

Do not ever do pulls or pushes or checkouts to the repository. Only git diff is acceptable. The user will handle all git operations.

Always apply small changes at a time, but do ensure that work is complete without the need for multiple prompts. Don't perform huge chunks of work in one single operation, because we will get rate-limited. Use sub-agents if necessary to break down big tasks into smaller, manageable pieces. But do ensure completeness after you're done. Things like doing the frontend but not the backend, or vice versa, are not acceptable.

Do not rely heavily on scripts as these have a high risk of corrupting the codebase if something goes wrong. Very sparse use of scripts is acceptable, but always ensure that you have verified the changes and that they are correct before finalizing.

Gender is heavily built into the application. Most calculations and statistics are separated by gender, and it's displayed heavily in the UI via blue/pink colors. Always keep this in mind when making changes or suggestions.

## Commits
The developer always handles git commits manually. Never commit, push, or create branches, and don't ask whether to commit. Never list commits under Pending, Decisions, or Future ideas/Suggestions.

## Project Overview
A Spring Boot 4.2 (Java 25) music library management application with Thymeleaf UI for tracking artists, albums, songs, and Last.fm play data. Uses SQLite database stored externally at ``C:/Music Stats DB/music-stats.db``.

## Architecture

### Domain Model (Normalized Schema)
- **Artist** - has many Albums and Songs, with foreign keys to lookup tables (Gender, Ethnicity, Genre, SubGenre, Language)
- **Album** - belongs to Artist, can override artist's genre/language
- **Song** - belongs to Artist and optionally Album, can have its own override values
- **Play** - play history imported from Last.fm CSVs, linked to Song via ``song_id``

- There are 3 main catalogs: Songs, Artists, and Albums, all of which are tied to the Play table which represents play counts.
- Secondary catalogs include Genres, Subgenres, Languages, Genders, Ethnicities.
- Primary catalogs have a list page which lists all items in a card layout. They have a detail page with even more stats and information.
- Secondary catalogs have a list page; their detail page is the shared Library page, see below.
- The distinction between Male and Female artists is essential to the entire app. The vast majority of its statistics and functionality are based on this differentiation.
- There are "overrides" across the application for attributes like genre, subgenre, language etc. The way these work is: if an override exists for a given item, that override value is considered the source of truth for all calculations. If it doesn't exist, then the value falls back to the parents (Artist is a "parent" of album, and album is a "parent" of song).

### Code Structure
src/main/java/library/
  controller/     # Spring MVC controllers (REST + Thymeleaf views)
  service/        # Business logic layer
  repository/     # JPA repositories + custom JDBC implementations
  entity/         # JPA entities (Artist, Album, Song, Play)
  dto/            # Data transfer objects for list cards (AlbumCardDTO, ArtistCardDTO, SongCardDTO, etc.)

### Repository Pattern
- Simple entities (lookups, images, charts, ``Play``) use ``JpaRepository`` interfaces; ``ArtistRepository`` adds a custom interface (``ArtistRepositoryCustom`` / ``ArtistRepositoryImpl``)
- ``SongRepository``, ``AlbumRepository`` and ``LookupRepository`` are plain ``JdbcTemplate`` classes, not JPA
- Complex queries use raw SQL via ``JdbcTemplate`` for SQLite compatibility
- Native queries build WHERE clauses dynamically for multi-filter searches (see ``ArtistRepositoryImpl.findArtistsWithStats()``)
- ``SongRepositoryImpl`` provides aggregate statistics (counts, total listening time)

### Entity Notes
- ``Song.java``, ``Artist.java``, ``Album.java``: Normalized schema with foreign keys to lookup tables
- ``Play.java``: Play history with ``@CsvBindByPosition`` annotations for Last.fm CSV import
- ``@Transient`` fields on entities populate display names and computed stats

## Development Workflow

### Build & Run
`./mvnw.cmd -DskipTests package` is the compile check. The live app (http://localhost:8080) runs from `music-stats.bat` and is user-run only. Agents run the app only through the dev environment below. New features must include focused test coverage for the behavior being added. If existing test coverage is thin, add the smallest practical tests around the new service, repository, controller, or UI behavior rather than leaving the feature untested.

### Vulnerability check (1st and 15th of every month)
Last check: 24/12/2026 (0 known vulnerabilities).

Part of the normal workflow, nothing runs it automatically. When working on or after the 1st or the 15th and the date above is older than that day, tell the developer it is due and do it after the task at hand:
1. **List every library**, including the ones our libraries bring in: `./mvnw.cmd dependency:list`. GitHub's alert emails may only cover what `pom.xml` names (jsoup was reported, Tomcat / Thymeleaf / Jackson were not), so no email does not mean no problem.
2. **Look them up** in the OSV database: POST `{"queries":[{"package":{"ecosystem":"Maven","name":"group:artifact"},"version":"x.y.z"}]}` to `https://api.osv.dev/v1/querybatch`, then `https://api.osv.dev/v1/vulns/<id>` for each hit's severity and fixed version. Send only library names and versions.
3. **Fix in `pom.xml`**: use the newest patch of the Spring Boot line in use, which fixes most of the libraries it manages (Tomcat, Spring, Jackson, Thymeleaf, Logback), then bump jsoup and opencsv. Do not pin a version Spring Boot manages unless it has no fixed release yet. Moving to a new Spring Boot line is the developer's decision; bring it up when the current one is near its end of support (4.2: 31/12/2027, see https://endoflife.date/spring-boot).
4. **Verify**: repeat steps 1 and 2, run the full test suite, open the main pages on the dev instance (the tests never start the app, so a setting a new version rejects only shows there), and run the compile check.
5. Update the "Last check" date. The live app only gets the fix with the developer's next production deploy.

Thymeleaf blocks static calls (`T(...)`), bean calls (`@bean.x()`) and anything named `param` inside `th:attr`, `th:data-*`, `th:utext`, `th:on*`, `th:replace` / `th:insert` arguments, and a `th:href` / `th:src` that is not an `@{...}` link; the page then fails to open. Put the value in a `th:with` variable first (`TemplateContractTest` checks this).

### Dev environment
Agents must always run and verify changes here, never against the live DB.
- **Dev DB:** `C:/Music Stats DB/music-stats-dev.db`, a small consistent slice of the live data (~270 artists incl. featured ones, ~110 albums with full tracklists, ~1,600 songs, ~65k plays incl. robertlover and some unmatched plays, all lookups, galleries, themes, tags, overrides, linked songs, chart / Billboard / TRL / cuntdown rows for those songs). Writes there are fine; it is disposable.
- **Start:** `music-stats-dev.bat` (repo root) stops only a Java process on port 8081, builds the dev DB if missing, then runs `mvnw spring-boot:run` with the `dev` profile (`src/main/resources/application-dev.properties`): http://localhost:8081. In Claude Code the same thing is the `music-stats-dev` entry in `.claude/launch.json` (preview_start). It compiles the working tree, so it always shows the current code.
- **Dev profile safety:** automated Last.fm imports are off (property and the dev DB's `app_config` `automation.enabled=false`, and the builder blanks the API key). Saved filters live in the `saved_filter` table, so dev ones stay in the dev DB (the builder copies the live rows); the dev profile also points the one-time legacy import at `music-stats-dev-saved-filters.properties` so it never renames the live file. Never run the app without the `dev` profile: the default profile points at the live DB.
- **Rebuild the dev DB:** stop the dev app, then run `tools/devdb/build-dev-db.bat`. It recreates the file from scratch in a few seconds with `tools/devdb/DevDatabaseBuilder.java`, which opens the live DB read-only. Rebuild after a schema change or when fresher data is needed.
- **Schema:** the builder applies `db_consolidated.sql` and the three `db_*_performance_indexes.sql` files (migrations are not replayed), then fixes whatever still differs from the live schema and prints it as "Schema drift". The scripts matched the live schema exactly on 17/11/2026, so a non-empty drift list means a schema change skipped `db_consolidated.sql`: add it there (plus a migration and `TestDatabaseSupport.createSchema()`) as usual. A new table also needs a line in `DevDatabaseBuilder.copyData()` to get rows (the builder warns about unhandled tables).
- **Stop it when done:** a dev server an agent starts (port 8081, or the 8082 / 8083 entries in `.claude/launch.json` when another session holds 8081) must be stopped by that same agent as soon as its testing is finished, before reporting back. Never leave one running, and never stop a dev server another session started.
- `music-stats.bat` and `deploy-prod.bat` stay user-run only.

### Database
- Schema: ``db_consolidated.sql`` (run manually in SQLite, not auto-generated), the full current schema of the live DB except the old backup tables
- DDL mode is ``none`` (``spring.jpa.hibernate.ddl-auto=none``)
- Indexes: ``db_*_performance_indexes.sql`` (detail, last_listened, timeframe)
- Migration scripts: ``migration_*.sql`` in the repo root, run by hand. A schema change also needs ``db_consolidated.sql`` and the hand-built test schema in ``TestDatabaseSupport.createSchema()`` updated.

## Key Patterns

### Filtering System
Controllers accept multi-value filter parameters with modes:
- includes / excludes / isnull / isnotnull
- Example: ?genre=1&genre=2&genreMode=includes filters for genres 1 OR 2

Filter SQL is built dynamically in the repositories with the ``util/SqlFilterHelper.appendXFilter()`` helpers.

Filters are always displayed in alphabetical order for consistency.

### Library page (`/library`)
One page shows any combination of genres, subgenres, languages, ethnicities, countries, genders, release years and listen years, e.g. `/library?gender=1&genre=16&genre=18&country=Mexico`. No picks = the whole library.
- Values of one measure mean any of them; different measures must all match. Old `/genres/1`, `/countries/Mexico` etc. redirect here with their filters. Build links with `Dimension.detailHref` / `CatalogMeasure.href`.
- The selector bar (`fragments/catalog-slice.html`, `catalog-slice.css` / `.js`, options from `CatalogFilters.selectors`) is shared with the Genres / Subgenres / Languages / Ethnicities / Countries lists. Picks are the filter panel's own chips (`.multi-select-chip` in `catalog-filters.css`) tinted by measure, and leave the menu once picked. A measure without values has no selector and no Mix tab.
- Cards about one item (ranks, Periods won, Where it sits) show only when exactly one value is picked on the whole page, and never for a listen year.
- Picked years with a gap (2019 + 2024) are counted exactly but their counts are not links, because the lists only take one date range (`CatalogFilters.linkable()`). Artist counts under a release year are not links either.

### Play Import Flow
1. Upload CSV via /plays/upload (file format: Last.fm export with positions 0=id, 1=date, 2=artist, 4=album, 6=song)
2. Stream-parse with OpenCSV (CsvBindByPosition annotations on Play.java)
3. Match to songs using normalized lookup key: artist||album||song (lowercase, trimmed)
4. Batch save in 2000-record transactions

### Weekly charts (self-updating)
Stored weekly charts always equal the plays; nobody generates them and there is no Generate button.
- The ``weekly_chart_*`` triggers on Play and Song queue the weeks a change touches in ``chart_regeneration_pending``, whichever code path or script made it. ``WeeklyChartSyncService`` creates them at startup and re-ranks the queued weeks after every write request and once a minute; the week in progress waits until it ends. Once a day, after 10 quiet minutes, a full check compares every week.
- New code that writes plays or moves songs between albums needs no chart call. Something else that changes the ranking (like combining linked songs) must queue its weeks.
- Ranking: plays, then earliest last play, then earliest first play that week, then lowest id (play dates only have minutes, so exact ties happen). A week goes by its Monday, so 1-6 January can sit in the old year's last week (``ChartService.weekKeySql``).
- With Combine linked songs on (the live setting), every version of a song counts towards one entry, always stored under the same main version (picked from the whole group, not just the versions played that week).
- A trigger change needs a new trigger name plus the same text in ``db_consolidated.sql`` (``WeeklyChartSyncTest`` compares them).
- Seasonal and yearly charts are hand-made and never touched by this.

### Linked songs (versions of one song)
With Combine linked songs on, all versions count as one song; with it off each stands alone. Always go through the setting.
- The main version comes from one rule, `SongLinkService.chooseMainSongId` (cleanest title, then release date, first play, name, id). Never write another.
- Plays, dates, ranks, the Plays tab, weekly chart runs and the plays / dates / charts filters use the whole group. Genre, language, album and the other attributes stay per version.
- `SongVersions` (which entry each version counts for) and `LinkedSongSql.sameSong` are the shared SQL pieces. Deleting plays or a song only looks at that version's own plays.
- Still per version on purpose: Hot 100, TRL and Cuntdown on the song page, and the seasonal / yearly editors.

### Album full listens (tracklists that grow)
Each full listen is judged against the tracklist the album had that day (`AlbumFullListenCalculator`), so songs added by a deluxe edition or reissue do not undo earlier listens.
- A song joins its album on `Song.album_added_date` ("Added to album" on the song page), or on its own release date when that is later than the album's, and never later than its first play. No such date = there from day one.
- An added date on or before the album's release date means "from day one", even if the song has a later release date of its own.
- An old tracklist never needs more songs than today's one does. Moving a song to another album clears its date.
- Album comebacks on the timeframe pages: a full listen after N years without one (Config page, Full listens, default 5). `comebackListenTimes` must find the same listens as the full pass without reading every play, and runs while the rest of the page is built, so it adds no wait.

### Date/Timezone Handling
Play dates from Last.fm are converted from UTC to Mexico City timezone. See Play.setPlayDate() for pattern parsing logic.
dd/MM/yyyy format is used throughout the application. mm/dd/yyyy should be avoided everywhere.
Flatpickr is used for date inputs in the UI, always use it when adding date input fields.

### Emoji policy
Please do not add emojis to the codebase. They cause encoding issues in some environments and can be distracting in code reviews.

### Lookup Tables
LookupRepository provides maps (id->name) for: Gender, Ethnicity, Genre, SubGenre, Language. These populate dropdowns and resolve FK display names.

### Images: shape by type (required)
Images are never circular: no `border-radius: 50%` / `999px` and no `clip-path: circle()` on a photo or cover, at any size (avatars, leaderboard thumbs, podiums included). Small rounded corners (4-10px) are fine.
- **Artists:** 2:3 portrait (width:height), e.g. `aspect-ratio: 2 / 3` or 24x36, 40x60, 120x180, with `object-fit: cover`.
- **Albums and songs:** the square cover as is (`aspect-ratio: 1`), with `object-fit: cover`.
- A shared thumb class that can show more than one type (e.g. `.rg-thumb` on the Reigns page) is square by default and gets a modifier for artists (`.rg-thumb.is-artist`).
- Circles stay fine for non-image things: legend dots, spinners, round icon buttons, pills.

### Song images: which one shows (required)
One rule for a song's picture, on every screen, list, table, card, search result and chart:

| Song's album | Album has an image | Song has an image | Shows |
|---|---|---|---|
| Yes | Yes | Either | The album's image |
| Yes | No | Yes | The song's image |
| Yes | No | No | The generic note |
| None | - | Yes | The song's image |
| None | - | No | The generic note |

- **Hover:** only the Songs list (cards and Table view) and the big image on the song page show the song's own image on hover, when the album and the song both have one. Everywhere else the album's image just stays. No other screen may add a hover swap.
- **Full strength:** images are never greyed, faded or dimmed, not even to say "this comes from the album" or "not picked". Dim the text instead. Only exception: hovering an artist on the collaborators map (Associations tab) fades the others as a spotlight; the developer chose to keep it.
- "Has an image" counts the main image and the gallery, for songs and albums alike.
- With Combine linked songs on, an entry shows the main version's image. Never mix in another version's image flags.
- **How to build it:** never write the choice again. `library.util.CoverUrls` is the only place that decides:
  - image flags known (lists sharing a query): `CoverUrls.song(...)`, or the `coverUrl` / `songCoverUrl` a DTO already has; null means the generic note. SQL flags come from `songHasImageSql` / `albumHasImageSql` / `SONG_COVER_COLUMNS_SQL`.
  - flags not known: `/songs/{id}/cover?thumbnail=true` (`CoverUrls.songCover(id)`), which decides on the server, with `onerror` showing the generic note.
  - `CoverUrls.songHover(...)` (`coverHoverUrl`) is for the two hover screens only.
  - `/songs/{id}/image` is the song's own image first: only for the song page, the hover image, the full-size viewer and the merge window's "Cover image" row. Never use it, or `/albums/{song.albumId}/image`, as a song's picture anywhere else.
- `SongImageRuleTest` fails the build when a page breaks any of this.

### Measure colours (required)
Genre, Ethnicity, Language and Country each have one colour, used everywhere a chart, tile or chip is coloured by that measure (the weekly chart breakdown tiles are the reference):
- **Genre** `#c4b5fd` violet (subgenres use the same violet; chips may lighten it), **Ethnicity** `#fde047` yellow, **Language** `#5eead4` teal, **Country** `#e8c49a` tan.
- Values of one measure are shades of its colour ranked by size: the biggest at full strength, fading evenly to 22% for the last, laid over the dark card (`#111114`). The breakdown tiles use fixed 20% steps with the same floor.
- Greys: Other / the rest `#71717a`, Unknown `#52525b`, empty slices `#26272d`. Gender keeps its blue / pink and never uses these hues.
- Defined in three places that must stay in step: the `--mc-*` variables in `static/css/global.css` (CSS uses `var(--mc-genre)` etc., with `color-mix` for tints), `static/js/measure-colors.js` (`MeasureColors.shade(measure, rank, count)`, reads those variables; load it before the chart script), and `library.util.MeasureColors` (server-drawn SVG such as the timeframe Mix over time).
- Current users: breakdown tiles (`breakdowns.css`, chart pages and lists), Table view chips (`catalog-table.css`), timeframe / catalog list winner chips (`catalog-list.css`), Catalogs Share over time (`catalog-share-history.js`), timeframe detail Mix over time, Playground breakdown history, catalog detail Periods won.

### Tables: floating headers (required)
Every data table must keep its header row visible while scrolling, so the developer never has to scroll back up to read the columns. Apply it to every new table, server-rendered or built in JS:
- Wrap the table in a div with `table-scroll` (add it to the existing wrapper class, e.g. `class="table-scroll dt-table-wrap"`) and put `sticky-head` on the `<table>`. Both live in `static/css/global.css`.
- `table-scroll` is a scroll box capped to the window height, so the header sticks inside it even when the table scrolls sideways. `static/js/table-scroll.js` (loaded on every page by the `nav-styles` fragment) releases the box (`is-page-scroll`) when the table fits the width, so the page keeps one scrollbar and the header sticks to the top of the window.
- `sticky-head` sticks the whole `<thead>`, so multi-row headers (group bands plus column names) stay stacked. Pinned left columns (`position: sticky; left`) still work inside it.
- Header cells must have an opaque background (no `rgba(...)` tints or `transparent`), otherwise rows show through. For a tint over a card colour, layer it: `background: linear-gradient(rgba(0,0,0,.18), rgba(0,0,0,.18)), var(--ad-bg)`.
- Do not wrap a table in `overflow-x: auto` / `overflow: hidden` without `table-scroll`: any overflow ancestor without a height cap silently kills the sticky header.
- Infinite scroll in a table view must work in both modes: check the scroll box's own `scrollTop` when it scrolls internally, and the window otherwise (see `isListViewNearBottom` in `static/js/graphs.js`).
- Tables inside a modal that already scrolls only need `sticky-head`, no `table-scroll` (e.g. the unmatched plays modal).
- Infinite-scroll sentinels go inside the `table-scroll` box, right after the table (see the chart overview tables in `static/js/chart-overview.js`), so an IntersectionObserver fires both when the box scrolls internally and when the page scrolls.
- Exception: tiny fixed-size tables that always fit on screen (the Consistency ledger).

## Conventions

### Controller Patterns
- GET /{entity}s -> list page with filters/pagination
- GET /{entity}s/{id} -> detail page
- POST /{entity}s/{id} -> update via form
- POST /{entity}s/create -> JSON API for creating
- /{entity}s/{id}/image -> CRUD for binary image blobs

### DTO Naming
- *CardDTO - compact view for list cards (e.g., ArtistCardDTO, AlbumCardDTO, SongCardDTO)
- *SongDTO / *AlbumDTO - nested data for detail pages (e.g., ArtistSongDTO, AlbumSongDTO)

### SQL in Services
Prefer JdbcTemplate over JPQL for:
- SQLite-specific syntax (e.g., last_insert_rowid())
- Complex aggregations with multiple JOINs
- Performance-critical filtered queries

## External Dependencies
- OpenCSV - CSV parsing for play imports
- JSoup - scrapes the Personal Cuntdown pages and unescapes names read from the iTunes library file
- Thymeleaf - Server-side HTML templating with fragments in templates/fragments/

## Important notes
- The GitHub repo is public: never put keys, passwords or tokens in any file in it. The Last.fm API key lives only in the database, entered on the Config page.
- Do not start, stop or restart the live application (port 8080, live DB). The user will handle this. The dev instance (port 8081, dev DB) is the only one agents may start and stop.

## Known data issues
- The robertlover initial Last.fm load (9,592 plays stacked on 13/02/2005 at 04:20-05:00) was spread over 16/04/2004 to 12/02/2005 on 25/12/2026. Those dates are estimates, not real listen dates: Vato's Cuntdown runs (first play on the debut day or the day before, more plays for higher positions, weekly play counts ranked like the cuntdown week, and a tail of plays after each run that fades like the real 2005-06 plays, so a retired big song tops the weekly chart in 7 of the 44 weeks) plus the developer's memory of that year. 351 of those plays, from songs that clearly came later, sit after 13/02/2005 near their first real plays or their cuntdown run. 13/02/2005 counts as a normal day again (77 real plays). Undo log: `C:/Music Stats DB/feb2005-redate-undo_2026-12-25.csv`.
- Other days with many plays stacked in the same minute (12/02/2016, 26/09/2017, etc.) still have approximate dates pending a fix. Sept/Dec 2014, Chris Brown on 05/04/2015 and the 01/01/2010 load were already re-dated; undo logs are in `C:/Music Stats DB/`.
- The 774 plays of the 01/01/2010 load were spread over 27/11/2009 to 11/01/2010 on 11/11/2026. Those dates are estimates (release dates, before/after listening trend, album play-throughs, and the developer's memory of when albums arrived), not real listen dates.

Additional rule:
- Any addition to sort options must also be added to the extended stats in the list and detail pages (the card More panel and the detail General tab), to the card sort value shown when that sort is active, and implemented as a new hidden column in the list page's Table view (so the column can be toggled from the table's Columns menu). Locations: the sort dropdown, card sort value and Table view header in `src/main/resources/templates/*/list.html`; the Table view columns, row cells, sort mapping and totals in `static/js/graphs.js` (despite its name, it is the catalog table module) with styles in `static/css/catalog-table.css`. Secondary catalog lists (genres, countries, years, etc.) build their table headers with `fragments/catalog-list-table.html`.

###Explicit requests to start/restart  the application
- We have a script to start/restart the application, but it should only be run when explicitly requested by the main developer. Do not start/restart the application without direct instruction to do so.
- The script is located at C:\Code\music-stats\music-stats.bat and should be run from the command line with appropriate permissions.
- Agents sometimes determine that they need to run the script with weird command line options, don't add anything, simply run the bat directly. It has been tested thoroughly and ran multiple times and worked each time without anything added.

###Explicit requests for production deployments.
- We have a script to deploy to production, but it should only be run when explicitly requested by the main developer. Do not run production deployment scripts without direct instruction to do so.
- The script is located at C:\Code\music-stats\deploy-prod.bat and should be run from the command line with appropriate permissions.
- Agents sometimes determine that they need to run the script with weird command line options, don't add anything, simply run the bat directly. It has been tested thoroughly and ran multiple times and worked each time without anything added.
