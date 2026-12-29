import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import { createRequire } from 'node:module';
import test from 'node:test';
import ts from 'typescript';
import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';

const require = createRequire(import.meta.url);
function harness({ activeTab = 'overview', reducedMotion = false } = {}) {
  let scrollState;
  const hooks = {
    ...React,
    useState(initial) {
      if (initial?.canScrollLeft !== undefined) {
        return [scrollState ?? initial, next => { scrollState = next; }];
      }
      return [initial === 'overview' ? activeTab : initial, () => {}];
    },
    useRef: initial => ({ current: initial }),
    useEffect() {},
    useCallback: callback => callback,
  };
  function load(file) {
    const exports = {};
    const code = ts.transpileModule(fs.readFileSync(new URL(file, import.meta.url), 'utf8'), {
      compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022, jsx: ts.JsxEmit.ReactJSX, esModuleInterop: true },
    }).outputText;
    vm.runInNewContext(code, {
      exports,
      URL,
      process: { env: {} },
      window: { matchMedia: () => ({ matches: reducedMotion }) },
      require(name) {
        if (name === 'react') return hooks;
        if (name === 'next/navigation') return { usePathname: () => '/' };
        if (name === 'next/link') return { __esModule: true, default: ({ children, ...props }) => React.createElement('a', props, children) };
        if (name === '@/components/ui/HorizontalScrollAffordance') return scroll;
        if (name.startsWith('@/')) return new Proxy({}, { get: (_, key) => key === 'cardClassName' ? '' : ({ children }) => children ?? null });
        return require(name);
      },
    });
    return exports;
  }
  const scroll = load('../components/ui/HorizontalScrollAffordance.tsx');
  return {
    scroll,
    topNav: () => load('../components/AppTopNav.tsx').AppTopNav,
    card: () => load('../components/ticker/TickerContextCard.tsx').TickerContextCard,
  };
}

test('top navigation buttons scroll the links and disappear when the links fit without buttons', () => {
  const AppTopNav = harness().topNav();
  const moves = [];
  function render(containerWidth, clientWidth, scrollLeft) {
    const wrapper = AppTopNav();
    const [nav] = wrapper.props.children;
    wrapper.props.ref.current = { clientWidth: containerWidth };
    nav.props.ref.current = { clientWidth, scrollWidth: 600, scrollLeft, scrollBy: ({ left }) => moves.push(left) };
    nav.props.onScroll();
    const [updatedNav, controls] = AppTopNav().props.children;
    updatedNav.props.ref.current = nav.props.ref.current;
    if (!controls) return [];
    assert.equal(controls.props.ariaControls, nav.props.id);
    return controls.type(controls.props).props.children;
  }
  const [left, right] = render(472, 400, 0);
  assert.equal(left.props.disabled, true);
  assert.equal(right.props.disabled, false);
  assert.equal(right.type, 'button');
  assert.equal(right.props['aria-label'], 'Scroll navigation right');
  right.props.onClick();
  const [back, end] = render(472, 400, 200);
  assert.equal(end.props.disabled, true);
  assert.equal(back.props.disabled, false);
  back.props.onClick();
  assert.deepEqual(moves, [300, -300]);
  assert.equal(render(610, 538, 0).length, 0);
});

test('ticker arrows are separate accessible buttons and only invoke scrolling', () => {
  const { scroll } = harness();
  const moves = [];
  const state = scroll.useHorizontalScrollAffordance();
  state.scrollRef.current = { clientWidth: 400, scrollBy: options => moves.push(options) };
  const controls = scroll.HorizontalScrollIndicators({
    canScrollLeft: true, canScrollRight: true, ariaControls: 'ticker-tab-strip',
    onScrollLeft: () => state.scrollByPage(-1), onScrollRight: () => state.scrollByPage(1),
  });
  const buttons = controls.props.children;
  assert.equal(buttons.length, 2);
  for (const button of buttons) {
    assert.equal(button.type, 'button');
    assert.equal(button.props['aria-controls'], 'ticker-tab-strip');
    button.props.onClick();
  }
  assert.equal(buttons[1].props['aria-label'], 'Scroll tabs right');
  assert.deepEqual(moves.map(move => [move.left, move.behavior]), [[-300, 'smooth'], [300, 'smooth']]);
});

test('scrolling honors reduced motion and disables arrows at the bounds', () => {
  const { scroll } = harness({ reducedMotion: true });
  const state = scroll.useHorizontalScrollAffordance();
  let behavior;
  state.scrollRef.current = { clientWidth: 300, scrollBy: options => { behavior = options.behavior; } };
  state.scrollByPage(1);
  assert.equal(behavior, 'auto');
  const controls = scroll.HorizontalScrollIndicators({ canScrollLeft: false, canScrollRight: false, onScrollLeft() {}, onScrollRight() {} });
  assert.ok(controls.props.children.every(button => button.props.disabled));
});

function renderTab(activeTab) {
  const Card = harness({ activeTab }).card();
  return renderToStaticMarkup(React.createElement(Card, { symbol: 'DEMO', overview: 'Overview content' }));
}

test('one tablist exposes Signals and Macro directly without empty controls', () => {
  const html = renderTab('overview');
  const labels = [...html.matchAll(/role="tab"[^>]*>([^<]+)<\/button>/g)].map(match => match[1]);
  assert.deepEqual(labels, ['Overview', 'Chart', 'Financials', 'Filings', 'Ownership', 'Insider', 'Congress', 'Government contracts', 'Signals', 'Macro Positioning']);
  assert.doesNotMatch(html, /More ticker sections|Scroll tabs|Valuations|ticker-tab-(news|research)/);
  assert.match(html, /aria-expanded="false" aria-controls="analyst-summary"/);
  for (const key of ['signals', 'macro']) {
    const selected = renderTab(key);
    assert.match(selected, new RegExp('id="ticker-tab-' + key + '"[^>]*aria-selected="true"'));
    assert.match(selected, new RegExp('role="tabpanel" id="ticker-panel-' + key + '" aria-labelledby="ticker-tab-' + key + '"'));
  }
});

test('retired ticker links have destinations and no creation shortcut', () => {
  const card = fs.readFileSync('components/ticker/TickerContextCard.tsx', 'utf8');
  const page = fs.readFileSync('app/ticker/[symbol]/page.tsx', 'utf8');
  assert.match(card, /research: "overview", news: "events"/);
  assert.doesNotMatch(page, /ResearchActions|canCreateResearch|researchItems=/);
  assert.match(page, /relatedResearchRequest = publicStalePageCache\s*\? getGeneratedResearchBriefCards/);
});

test('Filings retains all three sources', () => {
  const events = renderTab('events');
  assert.match(events, /Press Releases/);
  assert.match(events, /SEC Filings/);
  assert.match(events, /Disclosure Activity/);
});
