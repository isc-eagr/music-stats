// "Jump to" on the timeframe lists: opens the period's page as soon as every select has a pick
(function () {
    const form = document.getElementById('timeframeJump');
    if (!form) return;
    form.addEventListener('change', function () {
        if (Array.from(form.querySelectorAll('select')).every(select => select.value)) form.submit();
    });
    // Coming back with the browser's Back button starts from a blank picker again
    window.addEventListener('pageshow', () => form.reset());
})();
