/*
 * Measure colours for JS charts (AGENTS.md "Measure colours"): genre violet, ethnicity yellow, language teal,
 * country tan, read from the --mc-* variables in css/global.css. Values of a measure are shades of its colour
 * ranked by size: the biggest at full strength, fading evenly to 22% for the last, laid over the dark card
 * (same rule as library.util.MeasureColors on the server).
 */
window.MeasureColors = (() => {
    'use strict';
    const CARD = [17, 17, 20];
    const MIN_STRENGTH = 0.22;
    const ALIASES = { genres: 'genre', subgenre: 'genre', subgenres: 'genre', ethnicities: 'ethnicity',
        languages: 'language', countries: 'country' };
    const rgb = hex => [1, 3, 5].map(i => Number.parseInt(hex.slice(i, i + 2), 16));

    /** Base colour of a measure ("genre", "languages", ...) as a hex, or null for anything else. */
    function base(measure) {
        const key = ALIASES[measure] || measure;
        const value = getComputedStyle(document.documentElement).getPropertyValue(`--mc-${key}`).trim();
        return /^#[\da-f]{6}$/i.test(value) ? value : null;
    }

    /** Shade at t (0 = biggest, 1 = last) of a measure as [r, g, b]; null when the measure has no colour. */
    function shadeAt(measure, t) {
        const hex = base(measure);
        if (!hex) return null;
        const strength = 1 - (1 - MIN_STRENGTH) * Math.max(0, Math.min(1, t));
        return rgb(hex).map((v, i) => Math.round(CARD[i] + (v - CARD[i]) * strength));
    }

    /** Shade of rank (0 = biggest) among count ranked values, as [r, g, b]. */
    const shade = (measure, rank, count) => shadeAt(measure, count > 1 ? Math.min(rank, count - 1) / (count - 1) : 0);
    const hex = values => values && '#' + values.map(v => v.toString(16).padStart(2, '0')).join('');

    return { base, shade, shadeAt, hex };
})();
