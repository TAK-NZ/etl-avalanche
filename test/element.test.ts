import test from 'node:test';
import assert from 'node:assert';
import { readFileSync } from 'node:fs';

// task.ts calls Task.init() at module scope which requires an ETL environment,
// so these must be set before the dynamic import below
process.env.ETL_API = process.env.ETL_API || 'http://localhost:5001';
process.env.ETL_LAYER = process.env.ETL_LAYER || '1';
process.env.ETL_TOKEN = process.env.ETL_TOKEN || 'etl.test-token';

const { AVALANCHE_ELEMENT_VERSION, buildAvalancheElement, buildRegionFeatures, elevationBands, plainText, validHoursOf } = await import('../task.js');

// Forecasts captured from https://www.avalanche.net.nz/api/forecast on 2026-12-12: a region at High with two problems,
// and a region whose forecasting centre has closed for the season
const fixture = (name: string) => JSON.parse(readFileSync(new URL(`./fixtures/${name}.json`, import.meta.url), 'utf8'));
const high = fixture('forecast-region-7-high');
const closed = fixture('forecast-region-1-closed');
const wet = fixture('forecast-region-1-wet');

function elementFor(forecast = high, extra: Record<string, unknown> = {}) {
    return buildAvalancheElement({
        forecast,
        regionId: forecast.regionId,
        region: 'Aoraki/Mt Cook',
        level: 4,
        issued: '2026-12-11T05:16:36.000Z',
        expires: '2026-12-13T05:16:36.000Z',
        expired: false,
        validHours: 48,
        url: 'https://www.avalanche.net.nz/region/7',
        ...extra
    });
}

test('plainText takes the markup out and keeps the paragraphs', () => {
    assert.equal(plainText('<p>One <b>two</b>&nbsp;three</p><p>Four &amp; five</p>'), 'One two three\nFour & five');
    assert.equal(plainText('Line one<br>Line two<br/>Line three'), 'Line one\nLine two\nLine three');
    assert.equal(plainText('<p>a</p><p></p><p></p><p></p><p>b</p>'), 'a\n\nb');
    assert.equal(plainText('<span style="font-family: &#039;Times New Roman&#039;">text</span>'), 'text');
});

test('plainText leaves plain text alone, and nothing becomes nothing', () => {
    assert.equal(plainText('200cm of new snow has fallen.\n'), '200cm of new snow has fallen.');
    assert.equal(plainText(null), '');
    assert.equal(plainText(undefined), '');
    assert.equal(plainText(''), '');
});

test('plainText does not let script or markup through', () => {
    const out = plainText('<p>Hello</p><script>alert(1)</script><img src=x onerror=alert(1)>');
    assert.ok(!/[<>]/.test(out.replace('alert(1)', '')), out);
    assert.ok(out.startsWith('Hello'));
});

test('plainText puts each list item on its own line, and leaves out the content of a style or a script', () => {
    assert.equal(plainText('<ul><li>Wind slab</li><li>Storm slab</li></ul>'), 'Wind slab\nStorm slab');
    assert.equal(plainText('<style>p { color: red }</style><p>Text</p>'), 'Text');
    assert.equal(plainText('<p>One</p><script>var x = "<p>";</script><p>Two</p>'), 'One\nTwo');
});

test('plainText shortens a very long text', () => {
    const out = plainText(`<p>${'word '.repeat(5000)}</p>`);
    assert.ok(out.length <= 4000, `${out.length} characters`);
    assert.ok(out.endsWith('…'));
});

test('the bands run from the highest down, with the limits the website shows', () => {
    const bands = elevationBands(high.altitudeDanger).map(b => b._attributes);
    assert.deepEqual(bands.map(b => b.name), ['High Alpine', 'Alpine', 'Sub Alpine']);
    assert.deepEqual(bands.map(b => b.rating), [4, 3, -2]);
    assert.deepEqual([bands[0].min, bands[0].max], [2000, undefined], 'High Alpine is above 2000 m');
    assert.deepEqual([bands[1].min, bands[1].max], [1500, 2000], 'Alpine is 1500 to 2000 m');
    assert.deepEqual([bands[2].min, bands[2].max], [undefined, 1500], 'Sub Alpine is below 1500 m, which the API gives as altitudeFrom');
});

test('the limits of another region are its own', () => {
    const bands = elevationBands(wet.altitudeDanger).map(b => b._attributes);
    assert.deepEqual(bands.map(b => [b.min, b.max]), [[2300, undefined], [1800, 2300], [undefined, 1800]]);
});

test('bands are not named when there are not three of them', () => {
    const two = elevationBands(high.altitudeDanger.slice(0, 2)).map(b => b._attributes);
    assert.equal(two[0].name, undefined);
    assert.equal(two[1].name, undefined);
    assert.deepEqual([two[1].min, two[1].max], [1500, 2000]);
});

test('the element names its version, the region and the times', () => {
    const { _attributes } = elementFor();
    assert.equal(_attributes.version, AVALANCHE_ELEMENT_VERSION);
    assert.equal(_attributes.regionId, 7);
    assert.equal(_attributes.region, 'Aoraki/Mt Cook');
    assert.equal(_attributes.level, 4);
    assert.equal(_attributes.issued, '2026-12-11T05:16:36.000Z');
    assert.equal(_attributes.expires, '2026-12-13T05:16:36.000Z');
    assert.equal(_attributes.expired, false);
    assert.equal(_attributes.validHours, 48);
    assert.equal(_attributes.confidence, 'Low');
    assert.equal(_attributes.url, 'https://www.avalanche.net.nz/region/7');
});

test('the summary is text, with no markup and no forecaster', () => {
    const element = elementFor();
    assert.equal(element.summary?._text?.startsWith('Heavy snow for the last 2 days on the divide'), true);
    assert.ok(!JSON.stringify(element).includes('Jamie'), 'no forecaster is named in the element');
    assert.ok(!/<[a-z]/i.test(JSON.stringify(element)), 'no markup');
});

test('the problems come in order of priority, with their aspects and the time of day', () => {
    const problems = elementFor().problem!;
    assert.equal(problems.length, 2);
    const [storm, wetSlide] = problems.map(p => p._attributes!);
    assert.equal(storm.character, 'Storm Slab');
    assert.equal(storm.priority, 'Primary');
    assert.equal(storm.trend, 'Increasing');
    assert.equal(storm.likelihood, 4);
    assert.equal(storm.size, 2);
    assert.equal(storm.aspectsAlpine, 'n,ne,e,se,s');
    assert.equal(storm.aspectsHighAlpine, 'n,ne,e,se,s,sw,w,nw');
    assert.equal(storm.allDay, true);
    assert.equal('start' in storm, false, 'an all-day problem has no hours');
    assert.equal(wetSlide.character, 'Loose Wet');
    assert.equal(wetSlide.aspectsAlpine, 'n,ne,w,nw', 'in compass order, not the order the API lists them');
    assert.equal(wetSlide.allDay, false);
    assert.deepEqual([wetSlide.start, wetSlide.end], ['11:00', '16:00']);
    assert.ok(problems[0]._text?.startsWith('200cm of new snow'));
});

test('a problem with no aspects, or text, still has its attributes', () => {
    const forecast = structuredClone(high);
    forecast.avalancheDangers[1].aspects = {};
    forecast.avalancheDangers[1].description = '';
    const loose = elementFor(forecast).problem![1];
    assert.equal(loose._text, undefined);
    assert.equal('aspectsAlpine' in loose._attributes!, false);
    assert.equal(loose._attributes!.character, 'Loose Wet');
});

test('the confidence has its reasons, and the conditions their titles', () => {
    const element = elementFor();
    assert.deepEqual(element.reason?.map(r => r._text), high.confidenceReasons);
    assert.deepEqual(element.info?.map(i => i._attributes!.title), [
        'Recent Avalanche Activity', 'Current Snowpack Conditions', 'Mountain Weather', 'Sliding Danger'
    ]);
    assert.ok(element.info!.every(i => i._text && i._text.length > 0));
});

test('a section with no text is left out, and HTML in the others is taken out', () => {
    const element = elementFor(wet);
    const titles = element.info!.map(i => i._attributes!.title);
    assert.ok(titles.length >= 1);
    assert.ok(!JSON.stringify(element).includes('&nbsp;'));
    assert.ok(!JSON.stringify(element).includes('<p'));
    const closedElement = elementFor(closed);
    assert.equal(closedElement.info, undefined, 'a closed centre has no conditions');
    assert.equal(closedElement.reason, undefined);
    assert.equal(closedElement.problem, undefined);
});

test('a closed centre has an element with the notice and the bands the API gives', () => {
    const element = elementFor(closed, { level: 0, region: 'Tongariro' });
    assert.ok(element.summary?._text?.includes('has ended for the 2026 season'));
    assert.deepEqual(element.band!.map(b => b._attributes.rating), [-3, -3, -3]);
    assert.equal('confidence' in element._attributes, false);
});

test('an expired forecast says so', () => {
    assert.equal(elementFor(high, { expired: true })._attributes.expired, true);
});

test('the element is plain JSON of a size the CoT can carry', () => {
    const element = elementFor(wet);
    assert.deepEqual(JSON.parse(JSON.stringify(element)), element);
    assert.ok(JSON.stringify(element).length < 16 * 1024, `${JSON.stringify(element).length} bytes`);
});

test('the polygon marker and the icon point both carry the element, since either can be selected', () => {
    const features = buildRegionFeatures({
        regionId: 7,
        level: 4,
        color: 'rgb(239, 43, 47)',
        url: 'https://www.avalanche.net.nz/region/7',
        polygonCoordinates: [[[170, -43], [171, -43], [171, -44], [170, -43]]],
        centerCoords: [170.5, -43.5],
        baseProperties: { callsign: 'Avalanche Risk: Aoraki/Mt Cook - High (4)' },
        extensions: { avalanche: elementFor() }
    });
    const polygon = features.find(f => f.id === 'avalanche-7')!;
    const point = features.find(f => f.id === 'avalanche-7-center')!;
    for (const feature of [polygon, point]) {
        assert.equal((feature.properties.extensions as { avalanche: { _attributes: { version: string } } }).avalanche._attributes.version, AVALANCHE_ELEMENT_VERSION, feature.id);
    }
});

test('a region without a polygon has the element on its only point', () => {
    const features = buildRegionFeatures({
        regionId: 7, level: 4, color: 'x', url: 'u', polygonCoordinates: null, centerCoords: [170, -43],
        baseProperties: {}, extensions: { avalanche: elementFor() }
    });
    assert.equal(features.length, 1);
    assert.ok(features[0].properties.extensions);
});

test('a forecast is valid for the number of hours its period says', () => {
    assert.equal(validHoursOf('24hrs'), 24);
    assert.equal(validHoursOf('48hrs'), 48);
    assert.equal(validHoursOf('72hrs'), 72, 'a 72 hour forecast was treated as 24 hours');
    assert.equal(validHoursOf(' 48 hrs '), 48);
});

test('a forecast with no period, or one that is not hours, is valid for 24 hours', () => {
    for (const value of [null, undefined, '', 'weekly', '0hrs', '-48hrs', '48days']) {
        assert.equal(validHoursOf(value), 24, String(value));
    }
});
