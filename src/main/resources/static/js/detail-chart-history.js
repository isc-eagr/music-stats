/* Detail pages Chart History tab (fragments/detail-chart-history.html):
   scoreboard cells switch sections (and their Songs / Albums view), Songs / Albums switches, run bars loaded lazily from each
   card's run endpoint (click the bars for the run modal, both drawn by chart-run.js), and the Seasonal + Yearly calendar. */
(function () {
    'use strict';

    var MAX_PARALLEL = 4;
    var runCache = new Map();
    var queue = [];
    var running = 0;
    var observer = null;

    function init() {
        document.querySelectorAll('.chh').forEach(function (root) {
            bindBoard(root);
            bindSwitches(root);
            bindCalendar(root);
            restoreState(root);
            bindRuns(root);
        });
    }

    // State kept in the URL (detail-state.js) so a reload or an Include toggle comes back here:
    // chart = scoreboard cell key, chartView = songs / albums, chartPeriod = calendar cell id
    function record(name, value, defaultValue) {
        if (window.DetailState) {
            window.DetailState.setParam(name, value, defaultValue);
        }
    }

    // Opens the saved scoreboard cell (else the first one, so its songs / albums view shows), then any saved view or period
    function restoreState(root) {
        var state = window.DetailState;
        // chart is a cell key (weekly-songs); an older bare chart name (weekly) takes that chart's first cell
        var chart = state ? state.getParam('chart') : null;
        var boardCell = chart ? (root.querySelector('.chh-board-cell[data-chh-key="' + cssEscape(chart) + '"]')
            || root.querySelector('.chh-board-cell[data-chh-chart="' + cssEscape(chart) + '"]')) : null;
        boardCell = boardCell || root.querySelector('.chh-board-cell');
        if (boardCell) {
            activateCell(root, boardCell);
        }
        if (!state) {
            return;
        }
        var period = state.getParam('chartPeriod');
        var cell = period ? root.querySelector('[data-chh-cell="' + cssEscape(period) + '"]') : null;
        var view = state.getParam('chartView');
        var section = visibleSection(root);
        if (cell && section && section.contains(cell)) {
            view = cell.closest('[data-chh-view]').dataset.chhView;
        }
        if (view && section) {
            var btn = section.querySelector('[data-chh-view-btn="' + cssEscape(view) + '"]');
            if (btn) {
                activateView(section, btn);
                syncCell(root, section, view);
            }
        }
        if (cell) {
            selectCell(cell.closest('.chh-cal'), cell);
        }
    }

    function visibleSection(root) {
        var sections = root.querySelectorAll('[data-chh-section]');
        for (var i = 0; i < sections.length; i++) {
            if (!sections[i].hidden) return sections[i];
        }
        return null;
    }

    function cssEscape(value) {
        return window.CSS && CSS.escape ? CSS.escape(value) : String(value).replace(/["\\]/g, '\\$&');
    }

    if (document.readyState === 'loading') {
        document.addEventListener('DOMContentLoaded', init);
    } else {
        init();
    }

    // ── Scoreboard: a cell shows the section it targets, on its songs / albums view ──
    function firstCellKey(root) {
        var first = root.querySelector('.chh-board-cell');
        return first ? first.dataset.chhKey : null;
    }

    function bindBoard(root) {
        root.querySelectorAll('.chh-board-cell').forEach(function (cell) {
            cell.addEventListener('click', function () {
                activateCell(root, cell);
                record('chart', cell.dataset.chhKey, firstCellKey(root));
                record('chartView', null);
            });
        });
    }

    function activateCell(root, cell) {
        markCell(root, cell);
        var target = cell.dataset.chhTarget;
        var shown = null;
        root.querySelectorAll('[data-chh-section]').forEach(function (section) {
            section.hidden = section.dataset.chhSection !== target;
            if (!section.hidden) shown = section;
        });
        var btn = shown && shown.querySelector('[data-chh-view-btn="' + cssEscape(cell.dataset.chhRow) + '"]');
        if (btn) {
            activateView(shown, btn);
        }
    }

    function markCell(root, cell) {
        root.querySelectorAll('.chh-board-cell').forEach(function (c) {
            var on = c === cell;
            c.classList.toggle('is-active', on);
            c.setAttribute('aria-pressed', on ? 'true' : 'false');
        });
    }

    // After a Songs / Albums switch, light the same chart's cell on that row (when it charted there)
    function syncCell(root, section, view) {
        var active = root.querySelector('.chh-board-cell.is-active');
        if (!active || active.dataset.chhTarget !== section.dataset.chhSection) {
            return null;
        }
        var match = root.querySelector('.chh-board-cell[data-chh-chart="' + cssEscape(active.dataset.chhChart)
            + '"][data-chh-row="' + cssEscape(view) + '"]');
        if (match) {
            markCell(root, match);
        }
        return match;
    }

    // ── Songs / Albums switch inside a section ──
    function bindSwitches(root) {
        root.querySelectorAll('.chh-switch').forEach(function (group) {
            var section = group.closest('[data-chh-section]');
            group.querySelectorAll('[data-chh-view-btn]').forEach(function (btn) {
                btn.addEventListener('click', function () {
                    activateView(section, btn);
                    var match = syncCell(root, section, btn.dataset.chhViewBtn);
                    if (match) {
                        record('chart', match.dataset.chhKey, firstCellKey(root));
                        record('chartView', null);
                    } else {
                        record('chartView', btn.dataset.chhViewBtn);
                    }
                });
            });
        });
    }

    function activateView(section, btn) {
        var view = btn.dataset.chhViewBtn;
        section.querySelectorAll('[data-chh-view-btn]').forEach(function (b) {
            var on = b === btn;
            b.classList.toggle('is-active', on);
            b.setAttribute('aria-pressed', on ? 'true' : 'false');
        });
        section.querySelectorAll('[data-chh-view]').forEach(function (panel) {
            panel.hidden = panel.dataset.chhView !== view;
        });
        var sub = section.querySelector('.chh-title-sub');
        var text = sub && sub.getAttribute('data-chh-sub-' + view);
        if (text) {
            sub.textContent = text;
        }
    }

    // ── Calendar: a cell shows its period's entries ──
    function bindCalendar(root) {
        root.querySelectorAll('.chh-cal').forEach(function (grid) {
            grid.querySelectorAll('[data-chh-cell]').forEach(function (cell) {
                cell.addEventListener('click', function () {
                    selectCell(grid, cell);
                    record('chartPeriod', cell.dataset.chhCell);
                });
            });
        });
    }

    function selectCell(grid, cell) {
        var id = cell.dataset.chhCell;
        grid.querySelectorAll('[data-chh-cell]').forEach(function (c) {
            var on = c === cell;
            c.classList.toggle('is-selected', on);
            c.setAttribute('aria-pressed', on ? 'true' : 'false');
        });
        grid.querySelectorAll('[data-chh-period]').forEach(function (panel) {
            panel.hidden = panel.dataset.chhPeriod !== id;
        });
    }

    // ── Run bars (drawn by chart-run.js), loaded as the cards scroll into view ──
    function bindRuns(root) {
        var cards = root.querySelectorAll('.chh-hit[data-run-url]');
        if (!cards.length) {
            return;
        }
        if ('IntersectionObserver' in window) {
            if (!observer) {
                observer = new IntersectionObserver(function (entries) {
                    entries.forEach(function (entry) {
                        if (entry.isIntersecting) {
                            observer.unobserve(entry.target);
                            loadBars(entry.target);
                        }
                    });
                }, { rootMargin: '200px 0px' });
            }
            cards.forEach(function (card) { observer.observe(card); });
        } else {
            cards.forEach(loadBars);
        }
        cards.forEach(function (card) {
            var button = card.querySelector('.chh-run');
            if (button) {
                button.addEventListener('click', function () { openRunModal(root, card); });
            }
        });
    }

    function loadBars(card) {
        if (card.dataset.runState) {
            return;
        }
        card.dataset.runState = 'loading';
        var bars = card.querySelector('.chh-run-bars');
        if (bars) {
            bars.classList.add('is-loading');
        }
        fetchRun(card.dataset.runUrl).then(function (data) {
            card.dataset.runState = 'loaded';
            if (bars) {
                bars.classList.remove('is-loading');
                var weeks = (data && data.weeks) || [];
                window.ChartRun.renderBars(bars, window.ChartRun.trim(weeks), window.ChartRun.scaleOf(baseScale(card), weeks), card.dataset.unit, false);
            }
        }).catch(function () {
            card.dataset.runState = 'error';
            if (bars) {
                bars.classList.remove('is-loading');
            }
        });
    }

    function baseScale(card) {
        return parseInt(card.dataset.scale, 10) || 20;
    }

    function fetchRun(url) {
        if (runCache.has(url)) {
            return runCache.get(url);
        }
        var promise = new Promise(function (resolve, reject) {
            queue.push({ url: url, resolve: resolve, reject: reject });
            pump();
        });
        runCache.set(url, promise);
        promise.catch(function () { runCache.delete(url); });
        return promise;
    }

    function pump() {
        while (running < MAX_PARALLEL && queue.length) {
            var job = queue.shift();
            running++;
            fetch(job.url)
                .then(function (r) {
                    if (!r.ok) {
                        throw new Error('HTTP ' + r.status);
                    }
                    return r.json();
                })
                .then(job.resolve, job.reject)
                .finally(function () {
                    running--;
                    pump();
                });
        }
    }

    function openRunModal(root, card) {
        var url = card.dataset.runUrl;
        var dates = card.querySelector('.chh-hit-dates');
        window.ChartRun.openModal({
            host: root,
            head: card.querySelector('.chh-hit-head').cloneNode(true),
            id: url,
            load: function () {
                return fetchRun(url).then(function (data) {
                    return { weeks: (data && data.weeks) || [], scale: baseScale(card) };
                });
            },
            unit: card.dataset.unit,
            periodHref: card.dataset.periodHref,
            foot: dates ? Array.prototype.map.call(dates.children, function (d) { return d.cloneNode(true); }) : []
        });
    }
})();
