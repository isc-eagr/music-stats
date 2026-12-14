// Divider lines on the Seasonal / Yearly chart tables (charts/period-chart.html). Hovering a row shows a small
// button on its bottom edge that adds a line below that position, or removes the line already there. Lines belong
// to positions (a line below #12 stays below #12 while rows move), are kept per chart in this browser, and work on
// drafts and finalized charts alike.
(function (root) {
    'use strict';

    // Positions with a line below them, per list, saved under one key per period
    function createStore(storage, key) {
        let data = {};
        try {
            data = JSON.parse(storage.getItem(key) || '{}') || {};
        } catch (e) {
            data = {};
        }
        const save = () => {
            const kept = Object.fromEntries(Object.entries(data).filter(([, positions]) => positions.length));
            try {
                if (Object.keys(kept).length) storage.setItem(key, JSON.stringify(kept)); else storage.removeItem(key);
            } catch (e) { /* storage full or blocked: lines just stay for this visit */ }
        };
        return {
            positions: list => (data[list] || []).slice(),
            has: (list, position) => (data[list] || []).includes(position),
            toggle(list, position) {
                const current = data[list] || [];
                data[list] = current.includes(position)
                    ? current.filter(p => p !== position)
                    : current.concat(position).sort((a, b) => a - b);
                save();
                return data[list].includes(position);
            }
        };
    }

    function attach(page, state, storage) {
        const store = createStore(storage, 'pdLines:' + state.periodType + ':' + state.periodKey);
        page.querySelectorAll('tbody[data-pd-list]').forEach(body => {
            const list = body.dataset.pdList;
            const start = parseInt(body.dataset.pdStart || '1', 10);
            const render = () => {
                const rows = Array.from(body.querySelectorAll(':scope > tr.pd-row'));
                rows.forEach((row, index) => {
                    const position = start + index;
                    const on = store.has(list, position);
                    row.classList.toggle('pd-line-below', on);
                    const cell = row.querySelector('td.wk-c-pos');
                    if (!cell) return;
                    let btn = cell.querySelector('.pd-line-btn');
                    if (!btn) {
                        btn = document.createElement('button');
                        btn.type = 'button';
                        btn.className = 'pd-line-btn';
                        cell.appendChild(btn);
                    }
                    btn.dataset.pdLine = position;
                    btn.classList.toggle('pd-line-on', on);
                    btn.textContent = on ? '×' : '+';
                    btn.title = on ? 'Remove this line' : 'Add a line below this row';
                    btn.setAttribute('aria-label', btn.title);
                    btn.hidden = index === rows.length - 1 && !on && !body.querySelector('tr.pd-slot');
                });
            };
            body.addEventListener('click', event => {
                const btn = event.target.closest('.pd-line-btn');
                if (!btn) return;
                event.preventDefault();
                event.stopPropagation();
                store.toggle(list, parseInt(btn.dataset.pdLine, 10));
                render();
            });
            // Rows added, removed, dragged or sorted: put the lines back on their positions
            new MutationObserver(render).observe(body, { childList: true });
            render();
        });
    }

    root.periodChartLines = { createStore, attach };

    if (typeof document !== 'undefined') {
        const page = document.getElementById('periodChart');
        if (page) attach(page, root.periodChartState || {}, root.localStorage);
    }
})(typeof window !== 'undefined' ? window : globalThis);
