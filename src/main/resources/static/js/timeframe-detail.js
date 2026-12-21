/* Timeframe detail page: measure and step toggles of the Across card and the measure / catalog / step toggles
   of Mix over time (The Mix is mix-table.js, the top lists top-lists.js). */
(function () {
    'use strict';

    function press(buttons, active) {
        buttons.forEach((b) => {
            const on = b === active;
            b.classList.toggle('is-on', on);
            b.setAttribute('aria-pressed', String(on));
        });
    }

    function initAcross(card) {
        const measures = card.querySelectorAll('[data-tf-measure]');
        const steps = card.querySelectorAll('[data-tf-step]');
        let measure = 'plays';
        let step = steps.length ? steps[0].dataset.tfStep : (card.querySelector('[data-tf-pills]') || {}).dataset?.tfPills;

        function render() {
            card.querySelectorAll('[data-tf-stream]').forEach((svg) => { svg.toggleAttribute('hidden', svg.dataset.tfStream !== step + '-' + measure); });
            card.querySelectorAll('[data-tf-pills]').forEach((row) => { row.hidden = row.dataset.tfPills !== step; });
            card.querySelectorAll('[data-tf-pill]').forEach((pill) => { pill.hidden = pill.dataset.tfPill !== measure; });
        }

        measures.forEach((btn) => btn.addEventListener('click', () => {
            measure = btn.dataset.tfMeasure;
            press(measures, btn);
            render();
        }));
        steps.forEach((btn) => btn.addEventListener('click', () => {
            step = btn.dataset.tfStep;
            press(steps, btn);
            render();
        }));
    }

    /* Mix over time: one chart per catalog, step and measure */
    function initRiver(card) {
        const measures = card.querySelectorAll('[data-tf-river-measure]');
        const dims = card.querySelectorAll('[data-tf-river-dim]');
        const steps = card.querySelectorAll('[data-tf-river-step]');
        const first = ((card.querySelector('[data-tf-rv]') || {}).dataset?.tfRv || '').split('-');
        let measure = 'plays';
        let dim = dims.length ? dims[0].dataset.tfRiverDim : first[0];
        let step = steps.length ? steps[0].dataset.tfRiverStep : first[1];

        function render() {
            card.querySelectorAll('[data-tf-rv]').forEach((rv) => { rv.hidden = rv.dataset.tfRv !== dim + '-' + step + '-' + measure; });
        }

        card.querySelectorAll('.tf-rv-chart').forEach(initRiverHover);

        measures.forEach((btn) => btn.addEventListener('click', () => {
            measure = btn.dataset.tfRiverMeasure;
            press(measures, btn);
            render();
        }));
        dims.forEach((btn) => btn.addEventListener('click', () => {
            dim = btn.dataset.tfRiverDim;
            press(dims, btn);
            render();
        }));
        steps.forEach((btn) => btn.addEventListener('click', () => {
            step = btn.dataset.tfRiverStep;
            press(steps, btn);
            render();
        }));
    }

    /* Hovering a band names it: the band under the pointer (following the drawn curve between slice centres) lights up,
       the others fade, and a tip lists the slice's shares with that band first. */
    function initRiverHover(chart) {
        const svg = chart.querySelector('svg');
        const tip = chart.querySelector('.tf-rv-tip');
        const paths = Array.from(svg.querySelectorAll('path'));
        const hits = Array.from(chart.querySelectorAll('.tf-rv-hit > *'));
        const values = paths.map((p) => p.dataset.v.split(',').map(Number));
        const n = hits.length;
        if (!n || !tip) return;

        function clear() {
            svg.classList.remove('is-hl');
            paths.forEach((p) => p.classList.remove('is-on'));
            tip.hidden = true;
        }

        chart.addEventListener('mousemove', (e) => {
            const box = chart.getBoundingClientRect();
            const xf = Math.min(Math.max((e.clientX - box.left) / box.width, 0), 0.9999);
            const fromBottom = 1 - (e.clientY - box.top) / box.height;
            const u = Math.min(Math.max(xf * n - 0.5, 0), n - 1);
            const i0 = Math.floor(u), i1 = Math.min(i0 + 1, n - 1), t = u - i0;
            let cum = 0, on = paths.length - 1;
            for (let b = 0; b < paths.length; b++) {
                cum += (values[b][i0] + (values[b][i1] - values[b][i0]) * t) / 100;
                if (fromBottom <= cum + 1e-6) { on = b; break; }
            }
            const slice = Math.floor(xf * n);
            svg.classList.add('is-hl');
            paths.forEach((p, b) => p.classList.toggle('is-on', b === on));
            const rows = paths.map((p, b) => ({ b, name: p.dataset.name, color: p.style.fill, v: values[b][slice], empty: 'empty' in p.dataset }))
                .filter((r) => r.v > 0 || r.b === on)
                .sort((a, c) => (a.b === on ? -1 : c.b === on ? 1 : c.v - a.v));
            const hit = hits[slice];
            tip.replaceChildren();
            const head = document.createElement('p');
            head.className = 'tf-rv-tip-h';
            head.textContent = hit.dataset.name + (hit.dataset.total ? ' \u00b7 ' + hit.dataset.total : '');
            tip.appendChild(head);
            rows.forEach((r) => {
                const row = document.createElement('p');
                row.className = r.b === on ? 'is-on' : '';
                const sw = document.createElement('i');
                sw.style.background = r.color;
                const name = document.createElement('span');
                name.textContent = r.name;
                row.append(sw, name);
                if (!r.empty) {
                    const v = document.createElement('b');
                    v.textContent = r.v.toFixed(2) + '%';
                    row.appendChild(v);
                }
                tip.appendChild(row);
            });
            tip.hidden = false;
            const x = e.clientX - box.left, y = e.clientY - box.top;
            const left = x + 14 + tip.offsetWidth > box.width ? x - 14 - tip.offsetWidth : x + 14;
            tip.style.left = Math.max(0, left) + 'px';
            tip.style.top = Math.min(Math.max(0, y - tip.offsetHeight / 2), box.height - tip.offsetHeight) + 'px';
        });
        chart.addEventListener('mouseleave', clear);
    }

    document.addEventListener('DOMContentLoaded', () => {
        document.querySelectorAll('[data-tf-across]').forEach(initAcross);
        document.querySelectorAll('[data-tf-river]').forEach(initRiver);
    });
})();
