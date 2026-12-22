/* OpenBench — 8Chess theme interactions */
(function () {
    'use strict';

    function ready(fn) {
        if (document.readyState === 'loading') {
            document.addEventListener('DOMContentLoaded', fn);
        } else {
            fn();
        }
    }

    ready(function () {
        // Highlight the current sidebar destination.
        var path = (location.pathname.replace(/\/+$/, '') || '/');
        document.querySelectorAll('#sidebar li > a').forEach(function (link) {
            var href = link.getAttribute('href') || '';
            if (!href || href.indexOf('http') === 0 || href.indexOf('/8chess') === 0) return;
            var target = (href.replace(/\/+$/, '') || '/');
            var match = (path === target) ||
                (path === '/' && target === '/index') ||
                (target !== '/' && path.indexOf(target + '/') === 0) ||
                (target === '/manage' && path.indexOf('/manage/') === 0);
            if (match) link.parentElement.classList.add('active');
        });

        // Let wide tables scroll horizontally on small screens instead of
        // pushing the layout out of shape.
        document.querySelectorAll('#content table').forEach(function (table) {
            if (table.parentElement && table.parentElement.classList.contains('ob-table-wrap')) return;
            var wrap = document.createElement('div');
            wrap.className = 'ob-table-wrap';
            table.parentNode.insertBefore(wrap, table);
            wrap.appendChild(table);
        });

        // Stagger table rows so they settle in one after another.
        document.querySelectorAll('#content table tbody tr, #content table > tr').forEach(function (row, i) {
            if (row.classList.contains('table-header') ||
                row.classList.contains('table-small-header') ||
                row.classList.contains('table-spacer') ||
                row.classList.contains('table-spacer-small') ||
                row.classList.contains('filter-row')) {
                return;
            }
            row.style.setProperty('--ob-i', i);
        });

        // Close the mobile sidebar after choosing a destination or tapping the backdrop.
        document.querySelectorAll('#sidebar li > a').forEach(function (link) {
            link.addEventListener('click', function () {
                document.body.classList.remove('sidebar-open');
            });
        });

        document.addEventListener('click', function (e) {
            if (!document.body.classList.contains('sidebar-open')) return;
            var sidebar = document.getElementById('sidebar');
            var toggle = document.getElementById('sidebar-toggle');
            if (sidebar && !sidebar.contains(e.target) && toggle && !toggle.contains(e.target)) {
                document.body.classList.remove('sidebar-open');
            }
        });

        document.addEventListener('keydown', function (e) {
            if (e.key === 'Escape') document.body.classList.remove('sidebar-open');
        });
    });
})();
