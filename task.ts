import { Type, TSchema } from '@sinclair/typebox';
import { fetch } from '@tak-ps/etl';
import ETL, { Event, SchemaType, handler as internal, local, InvocationType, DataFlowType } from '@tak-ps/etl';
import { Parser } from 'htmlparser2';

// Avalanche danger level icon mapping
const AVALANCHE_ICONS: Record<number, string> = {
    0: 'bb4df0a6-ca8d-4ba8-bb9e-3deb97ff015e:NaturalHazards/NH.41B.Avalanche.DangerLevel0.Label.png',
    1: 'bb4df0a6-ca8d-4ba8-bb9e-3deb97ff015e:NaturalHazards/NH.42B.Avalanche.DangerLevel1.Label.png',
    2: 'bb4df0a6-ca8d-4ba8-bb9e-3deb97ff015e:NaturalHazards/NH.43B.Avalanche.DangerLevel2.Label.png',
    3: 'bb4df0a6-ca8d-4ba8-bb9e-3deb97ff015e:NaturalHazards/NH.44B.Avalanche.DangerLevel3.Label.png',
    4: 'bb4df0a6-ca8d-4ba8-bb9e-3deb97ff015e:NaturalHazards/NH.45B.Avalanche.DangerLevel4and5.Label.png',
    5: 'bb4df0a6-ca8d-4ba8-bb9e-3deb97ff015e:NaturalHazards/NH.45B.Avalanche.DangerLevel4and5.Label.png'
};

const AVALANCHE_COLORS: Record<number, string> = {
    5: 'rgb(0, 0, 0)',
    4: 'rgb(239, 43, 47)',
    3: 'rgb(248, 151, 44)',
    2: 'rgb(255, 244, 31)',
    1: 'rgb(84, 187, 81)',
    0: 'rgb(128, 128, 128)'
};

const VALID_REGIONS = [1, 2, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 15];

// NZ timezone formatters. `timeZone: 'Pacific/Auckland'` handles the NZST/NZDT
// daylight saving transition automatically - do not hardcode a +12/+13 offset.
const NZ_DATE_FORMAT = new Intl.DateTimeFormat('en-NZ', {
    timeZone: 'Pacific/Auckland',
    day: '2-digit', month: '2-digit', year: 'numeric'
});
const NZ_TIME_FORMAT = new Intl.DateTimeFormat('en-NZ', {
    timeZone: 'Pacific/Auckland',
    hour: '2-digit', minute: '2-digit', hour12: false
});
const NZ_TZ_NAME_FORMAT = new Intl.DateTimeFormat('en-NZ', {
    timeZone: 'Pacific/Auckland',
    timeZoneName: 'short'
});

const NZ_LONG_OFFSET_FORMAT = new Intl.DateTimeFormat('en-NZ', {
    timeZone: 'Pacific/Auckland',
    timeZoneName: 'longOffset'
});

/** Returns the Pacific/Auckland UTC offset, in minutes, at the given instant. */
function getAucklandOffsetMinutes(date: Date): number {
    const offsetPart = NZ_LONG_OFFSET_FORMAT.formatToParts(date)
        .find((part) => part.type === 'timeZoneName')?.value ?? 'GMT+12:00';
    const match = offsetPart.match(/GMT([+-])(\d{2}):(\d{2})/);
    if (!match) return 12 * 60;
    const [, sign, hours, minutes] = match;
    return (sign === '-' ? -1 : 1) * (Number(hours) * 60 + Number(minutes));
}

/**
 * Parses the upstream API's naive `YYYY-MM-DD HH:MM:SS` timestamps (no
 * timezone designator, confirmed to be NZ local time, not UTC) into a
 * correct UTC `Date`. Resolves the NZST/NZDT offset via `Intl.DateTimeFormat`
 * rather than a hardcoded +12/+13, so it stays correct across DST transitions.
 */
function parseNZNaiveDateTime(naiveStr: string): Date {
    const match = naiveStr.match(/^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2}):(\d{2})/);
    if (!match) return new Date(naiveStr);
    const [, year, month, day, hour, minute, second] = match;
    const naiveUtcMs = Date.UTC(
        Number(year), Number(month) - 1, Number(day),
        Number(hour), Number(minute), Number(second)
    );
    // Resolve offset using the naive instant, then re-resolve using the
    // corrected instant to handle the (rare) case where the naive time
    // falls right on a DST boundary.
    const offset1 = getAucklandOffsetMinutes(new Date(naiveUtcMs));
    const offset2 = getAucklandOffsetMinutes(new Date(naiveUtcMs - offset1 * 60000));
    return new Date(naiveUtcMs - offset2 * 60000);
}

/**
 * Floored relative time between `target` and `reference`, e.g. "3 hours ago"
 * or "in 2 days". Uses floor (not round) so an event doesn't jump to the next
 * unit a few seconds after crossing the boundary.
 */
function formatRelativeTime(target: Date, reference: Date): string {
    const diffMs = reference.getTime() - target.getTime();
    const isPast = diffMs >= 0;
    const absMs = Math.abs(diffMs);

    const minutes = Math.floor(absMs / (60 * 1000));
    const hours = Math.floor(absMs / (60 * 60 * 1000));
    const days = Math.floor(absMs / (24 * 60 * 60 * 1000));

    let value: number;
    let unit: string;
    if (hours < 1) {
        value = minutes;
        unit = 'minute';
    } else if (hours < 24) {
        value = hours;
        unit = 'hour';
    } else {
        value = days;
        unit = 'day';
    }

    const label = `${value} ${unit}${value === 1 ? '' : 's'}`;
    return isPast ? `${label} ago` : `in ${label}`;
}

/**
 * Formats an ISO 8601 UTC timestamp as NZ local time, human formatted:
 * `DD/MM/YYYY, HH:mm <NZST|NZDT> (<relative time>)`
 */
function formatNZLocal(isoString: string, reference: Date): string {
    const date = new Date(isoString);
    const datePart = NZ_DATE_FORMAT.format(date);
    const timePart = NZ_TIME_FORMAT.format(date);
    const tzPart = NZ_TZ_NAME_FORMAT.formatToParts(date)
        .find((part) => part.type === 'timeZoneName')?.value ?? '';
    const relative = formatRelativeTime(date, reference);
    return `${datePart}, ${timePart} ${tzPart} (${relative})`;
}

/**
 * Given a forecast's true expiry time that has already passed, steps
 * forward in fixed 24h increments until the result is in the future.
 * Used only for the CoT `stale` value - ATAK drops CoTs once `stale` has
 * passed, so an already-expired forecast still needs a future `stale` to
 * remain visible. Stepping in 24h increments (rather than `now + 24h`)
 * means the computed value only changes once per day instead of on every
 * ETL run, avoiding needless CoT churn for a forecast that hasn't updated.
 */
function extendPastExpiry(trueExpires: Date, now: Date): Date {
    let candidate = trueExpires;
    while (candidate.getTime() <= now.getTime()) {
        candidate = new Date(candidate.getTime() + 24 * 60 * 60 * 1000);
    }
    return candidate;
}

// The forecast as https://www.avalanche.net.nz/api/forecast returns it. Only what the task reads is typed
export interface RawBand {
    rating: number;
    description?: string;
    altitudeFrom?: number;
    altitudeTo?: number;
}
export interface RawProblem {
    priority?: string;
    priority_level?: number;
    description?: string;
    time?: { start?: string; end?: string; isAllDay?: boolean };
    trend?: string;
    character?: { title?: string };
    likelihood?: number;
    size?: number;
    // `a` (Alpine) and `ha` (High Alpine), each keyed by the compass directions that are affected. The values are always 0
    aspects?: Record<string, Record<string, unknown>>;
}
export interface RawForecast {
    regionId: number;
    created: string;
    validPeriod?: string | null;
    altitudeDanger: RawBand[];
    avalancheDangers?: RawProblem[];
    importantInformation?: string | null;
    confidenceLevel?: string | null;
    confidenceReasons?: string[];
    additionalInformation?: Array<{ title?: string; content?: string | null }>;
}
// The version of the `<avalanche>` detail element, which cloudtak-plugin-avalanche reads. Raise it when an attribute
// changes meaning or goes away, so that an older plugin says it cannot read the element instead of showing something
// wrong. Adding an attribute does not need a new version.
export const AVALANCHE_ELEMENT_VERSION = '1';
// Longest text sent for one field, in characters. A forecast's text is a few hundred words, and a CoT goes to every
// device, so a forecaster pasting a long report does not make the element large
const MAX_TEXT = 4000;
// The names the website gives the three elevation bands, from the highest down. The API does not name them
const BAND_NAMES = ['High Alpine', 'Alpine', 'Sub Alpine'];
const ASPECT_ORDER = ['n', 'ne', 'e', 'se', 's', 'sw', 'w', 'nw'];
type ElementAttributes = Record<string, string | number | boolean>;
type ElementText = { _attributes?: ElementAttributes; _text?: string };
export interface AvalancheElement {
    _attributes: ElementAttributes;
    summary?: ElementText;
    band?: Array<{ _attributes: ElementAttributes }>;
    problem?: ElementText[];
    reason?: ElementText[];
    info?: ElementText[];
}
// The text of the HTML the forecasters write in, with a line break where a paragraph or a break was. Markup never reaches
// the CoT: a region writes plain text and another writes HTML, and the Avalanche tab must not render either as markup
const BLOCK_TAGS = new Set(['p', 'li', 'ul', 'ol', 'div', 'h1', 'h2', 'h3', 'h4', 'h5', 'h6', 'tr']);
export function plainText(html: string | null | undefined): string {
    if (!html) return '';
    let out = '';
    // The content of a script or a style is code and not text
    let code = 0;
    const parser = new Parser({
        onopentag(name) {
            if (name === 'script' || name === 'style') code++;
            else if (name === 'br') out += '\n';
        },
        ontext(text) {
            if (!code) out += text;
        },
        onclosetag(name) {
            if (name === 'script' || name === 'style') code--;
            else if (BLOCK_TAGS.has(name)) out += '\n';
        }
    }, { decodeEntities: true });
    parser.write(html);
    parser.end();
    const text = out
        .replace(/\u00a0/g, ' ')
        .replace(/[ \t]+/g, ' ')
        .replace(/ ?\n ?/g, '\n')
        .replace(/\n{3,}/g, '\n\n')
        .trim();
    return text.length > MAX_TEXT ? `${text.slice(0, MAX_TEXT - 1).trimEnd()}…` : text;
}
// The elevation bands from the highest down, with the limits the website shows. The API gives the lowest band the limit
// it lies BELOW as its `altitudeFrom` (the website's "Sub Alpine, below 1500 metres" is `altitudeFrom: 1500`), the highest
// band the limit it lies above, and the one between both
export function elevationBands(bands: RawBand[]): Array<{ _attributes: ElementAttributes }> {
    return bands.map((band, i) => {
        const lowest = i > 0 && i === bands.length - 1 && band.altitudeTo === undefined;
        const attributes: ElementAttributes = { rating: band.rating };
        if (bands.length === BAND_NAMES.length) attributes.name = BAND_NAMES[i];
        if (lowest) {
            if (band.altitudeFrom !== undefined) attributes.max = band.altitudeFrom;
        } else {
            if (band.altitudeFrom !== undefined) attributes.min = band.altitudeFrom;
            if (band.altitudeTo !== undefined) attributes.max = band.altitudeTo;
        }
        const description = plainText(band.description).replace(/\s*\n\s*/g, ' ');
        if (description) attributes.description = description;
        return { _attributes: attributes };
    });
}
function aspectList(aspects: Record<string, unknown> | undefined): string | undefined {
    if (!aspects) return undefined;
    const present = ASPECT_ORDER.filter(name => name in aspects);
    return present.length ? present.join(',') : undefined;
}
// The forecast of a region as a CoT detail element, in the shape CloudTAK carries a detail element in as
// `properties.extensions` (`_attributes` are the XML attributes, `_text` the text, a repeated child is a list). The remarks
// hold the summary for a person to read, this is for the Avalanche tab of CloudTAK to draw. ATAK ignores a detail element
// it does not know. Times are UTC, as the tab shows them in the time zone of the device.
export function buildAvalancheElement(opts: {
    forecast: RawForecast;
    regionId: number;
    region: string;
    level: number;
    issued: string;
    expires?: string;
    expired: boolean;
    validHours: number;
    url: string;
}): AvalancheElement {
    const { forecast } = opts;
    const attributes: ElementAttributes = {
        version: AVALANCHE_ELEMENT_VERSION,
        regionId: opts.regionId,
        region: opts.region,
        level: opts.level,
        issued: opts.issued,
        expired: opts.expired,
        validHours: opts.validHours,
        url: opts.url
    };
    if (opts.expires) attributes.expires = opts.expires;
    if (forecast.confidenceLevel) attributes.confidence = forecast.confidenceLevel;
    const element: AvalancheElement = { _attributes: attributes };
    const summary = plainText(forecast.importantInformation);
    if (summary) element.summary = { _text: summary };
    if (forecast.altitudeDanger?.length) element.band = elevationBands(forecast.altitudeDanger);
    const problems = [...(forecast.avalancheDangers ?? [])]
        .sort((a, b) => (a.priority_level ?? 99) - (b.priority_level ?? 99))
        .map((p): ElementText => {
            const a: ElementAttributes = { allDay: p.time?.isAllDay === true };
            if (p.priority) a.priority = p.priority;
            if (p.character?.title) a.character = p.character.title;
            if (p.trend) a.trend = p.trend;
            if (p.likelihood !== undefined) a.likelihood = p.likelihood;
            if (p.size !== undefined) a.size = p.size;
            if (p.time?.isAllDay !== true && p.time?.start && p.time.end) {
                a.start = p.time.start.slice(0, 5);
                a.end = p.time.end.slice(0, 5);
            }
            const high = aspectList(p.aspects?.ha);
            const alpine = aspectList(p.aspects?.a);
            if (high) a.aspectsHighAlpine = high;
            if (alpine) a.aspectsAlpine = alpine;
            const text = plainText(p.description);
            return text ? { _attributes: a, _text: text } : { _attributes: a };
        });
    if (problems.length) element.problem = problems;
    const reasons = (forecast.confidenceReasons ?? []).map(r => plainText(r)).filter(Boolean);
    if (reasons.length) element.reason = reasons.map(r => ({ _text: r }));
    const info = (forecast.additionalInformation ?? [])
        .map(i => ({ title: i.title, text: plainText(i.content) }))
        .filter((i): i is { title: string; text: string } => !!i.title && !!i.text);
    if (info.length) element.info = info.map(i => ({ _attributes: { title: i.title }, _text: i.text }));
    return element;
}
// How long a forecast is valid for, from the `validPeriod` the API gives (`24hrs`, `48hrs` or `72hrs`). A forecast with none, or
// one that is not a number of hours, is valid for 24 hours, as it has always been treated
export function validHoursOf(validPeriod: string | null | undefined): number {
    const match = /^\s*(\d{1,3})\s*hrs?\s*$/i.exec(validPeriod ?? '');
    const hours = match ? Number(match[1]) : 0;
    return hours > 0 ? hours : 24;
}
interface RegionInfo {
    id: number;
    title: string;
    latitude: number;
    longitude: number;
    geometry: string;
}

const Env = Type.Object({
    'Timeout': Type.Number({
        description: 'Request timeout in milliseconds',
        default: 30000
    })
});

const AvalancheProperties = Type.Object({
    dangerLevel: Type.Number({
        description: 'Avalanche danger level (0-5)'
    }),
    dangerLevelText: Type.String({
        description: 'Human readable danger level'
    }),
    region: Type.String({
        description: 'Avalanche region name'
    }),
    regionId: Type.Number({
        description: 'Avalanche region ID'
    }),
    description: Type.String({
        description: 'Forecast description'
    }),
    issuedUTC: Type.String({
        description: 'Forecast issue time, raw ISO 8601 UTC string'
    }),
    issuedLocal: Type.String({
        description: 'Forecast issue time, NZ local time, human formatted'
    }),
    expiresUTC: Type.Optional(Type.String({
        description: 'Forecast expiry time, raw ISO 8601 UTC string'
    })),
    expiresLocal: Type.Optional(Type.String({
        description: 'Forecast expiry time, NZ local time, human formatted'
    })),
    expired: Type.Boolean({
        description: 'True if the forecast is already past its expiry time as returned by the source API'
    })
});

interface AvalancheData {
    location: string;
    level: number;
    levelText: string;
    description: string;
    start: string;
    expires: string;
    url: string;
    validHours: number;
    forecast: RawForecast;
}

interface RegionFeature {
    id: string;
    type: 'Feature';
    properties: Record<string, unknown>;
    geometry: { type: 'Point'; coordinates: number[] } | { type: 'Polygon'; coordinates: number[][][] };
}

/**
 * Builds the GeoJSON features submitted for a region: a polygon marker and a
 * separate icon point.
 *
 * Polygon (`avalanche-<id>`): CloudTAK (node-cot >= 14.58.0) converts a
 * Polygon with a marker `type` (here `a-f-X-i-g-a`) into a marker CoT with a
 * `<shape><polyline>`, which ATAK removes together with the marker once
 * `stale` passes. Do not use a `u-*` drawing type: those never expire in ATAK.
 * The marker only exists to own the polygon, so it is made invisible with
 * `marker-opacity: 0` (written as `<color argb>` with alpha 0). Do NOT give it
 * an `icon`: a valid `usericon` makes ATAK move the marker to another map
 * group, which deletes the polygon it owns. ATAK shows an unknown-type "?"
 * icon for a marker without one, hence the transparency.
 *
 * Icon point (`avalanche-<id>-center`): carries the danger level icon, since
 * the polygon marker cannot.
 *
 * Both carry the detail `extensions`, because either can be selected on the
 * map and the Avalanche tab of the CloudTAK plugin only shows for a marker
 * that has them.
 *
 * Without a polygon, only the icon point is returned.
 */
export function buildRegionFeatures(opts: {
    regionId: number;
    level: number;
    color: string;
    url: string;
    polygonCoordinates: number[][][] | null;
    centerCoords: [number, number];
    baseProperties: Record<string, unknown>;
    // Detail elements for both features, since either can be selected: the polygon is the larger target on the map
    extensions?: Record<string, unknown>;
}): RegionFeature[] {
    const { regionId, level, color, url, polygonCoordinates, centerCoords, baseProperties, extensions } = opts;

    // Emitted as <marti archive="false"> so TAK Server does not archive these
    // periodically refreshed forecasts (needs node-cot >= 14.57.1)
    const common = { marti_archive: false };

    const features: RegionFeature[] = [];

    if (polygonCoordinates) {
        features.push({
            id: `avalanche-${regionId}`,
            type: 'Feature',
            properties: {
                ...baseProperties,
                ...common,
                'marker-color': '#808080',
                'marker-opacity': 0,
                stroke: color,
                'stroke-opacity': 0.4,
                'stroke-width': 2,
                'stroke-style': 'solid',
                'fill-opacity': 0.4,
                fill: color,
                ...(extensions ? { extensions } : {})
            },
            // Lon/lat only: a 0 altitude would be sent as an absolute 0 m HAE
            // vertex, whereas ATAK clamps vertices without altitude to terrain
            geometry: {
                type: 'Polygon',
                coordinates: polygonCoordinates.map((ring) => ring.map(([lon, lat]) => [lon, lat]))
            }
        });
    }

    features.push({
        id: `avalanche-${regionId}-center`,
        type: 'Feature',
        properties: {
            ...baseProperties,
            ...common,
            icon: AVALANCHE_ICONS[level] || AVALANCHE_ICONS[0],
            ...(extensions ? { extensions } : {}),
            links: [{
                uid: `avalanche-${regionId}-center`,
                relation: 'r-u',
                mime: 'text/html',
                url,
                remarks: 'Avalanche Forecast Details'
            }]
        },
        geometry: { type: 'Point', coordinates: centerCoords }
    });

    return features;
}

// The task publishes a single unnamed Output schema, which @tak-ps/etl exposes under this id.
// A submission that names it is styled by the layer's CloudTAK Field Mappings for it; one that
// does not is posted to the legacy /cot endpoint, which only applies the layer's legacy Styles
export const OUTPUT_SCHEMA_ID = 'default';

export default class Task extends ETL {
    static name = 'etl-avalanche';
    static flow = [DataFlowType.Incoming];
    static invocation = [InvocationType.Schedule];

    async schema(
        type: SchemaType = SchemaType.Input,
        flow: DataFlowType = DataFlowType.Incoming
    ): Promise<TSchema> {
        if (flow === DataFlowType.Incoming) {
            if (type === SchemaType.Input) {
                return Env;
            } else {
                return AvalancheProperties;
            }
        } else {
            return Type.Object({});
        }
    }

    private async getRegionInfo(regionId: number, timeout: number): Promise<RegionInfo | null> {
        try {
            const url = `https://www.avalanche.net.nz/api/region/${regionId}`;
            const controller = new AbortController();
            const timeoutId = setTimeout(() => controller.abort(), timeout);

            const response = await fetch(url, {
                signal: controller.signal,
                headers: {
                    'User-Agent': 'Mozilla/5.0 (compatible; TAK-NZ-ETL/1.0)'
                }
            });

            clearTimeout(timeoutId);

            if (!response.ok) {
                console.warn(`Failed to fetch region info ${regionId}: ${response.status}`);
                return null;
            }

            const data = await response.json() as {
                id: number;
                title: string;
                latitude: number;
                longitude: number;
                geometry: string;
            };
            return {
                id: data.id,
                title: data.title,
                latitude: data.latitude,
                longitude: data.longitude,
                geometry: data.geometry
            };

        } catch (error) {
            console.error(`Error fetching region info ${regionId}:`, error);
            return null;
        }
    }

    private async getForecastData(regionId: number, timeout: number): Promise<AvalancheData | null> {
        try {
            const url = `https://www.avalanche.net.nz/api/forecast`;
            const controller = new AbortController();
            const timeoutId = setTimeout(() => controller.abort(), timeout);

            const response = await fetch(url, {
                signal: controller.signal,
                headers: {
                    'User-Agent': 'Mozilla/5.0 (compatible; TAK-NZ-ETL/1.0)',
                    'Accept': 'application/json'
                }
            });

            clearTimeout(timeoutId);

            if (!response.ok) {
                console.warn(`Failed to fetch forecasts: ${response.status}`);
                return null;
            }

            const data = await response.json() as {
                forecasts: RawForecast[];
            };
            
            if (!data.forecasts || data.forecasts.length === 0) {
                console.warn(`No forecasts available`);
                return null;
            }

            // Filter forecasts for this region and get the most recent one
            const regionForecasts = data.forecasts.filter(f => f.regionId === regionId);
            if (regionForecasts.length === 0) {
                console.warn(`No forecasts available for region ${regionId}`);
                return null;
            }

            // Get the most recent forecast (they should be sorted by creation date)
            const forecast = regionForecasts[0];
            
            // Calculate overall danger level (use highest altitude rating)
            let maxRating = 0;
            let ratingDescription = 'No rating available';
            
            if (forecast.altitudeDanger && forecast.altitudeDanger.length > 0) {
                for (const altitude of forecast.altitudeDanger) {
                    if (altitude.rating > maxRating && altitude.rating > 0) {
                        maxRating = altitude.rating;
                        ratingDescription = altitude.description ?? ratingDescription;
                    }
                }
            }

            // Handle special case for insufficient snow
            if (maxRating === 0) {
                const insufficientSnow = forecast.altitudeDanger?.find(a => a.rating === -2);
                if (insufficientSnow) {
                    maxRating = 0;
                    ratingDescription = insufficientSnow.description ?? ratingDescription;
                }
            }

            // `forecast.created` is a naive NZ local timestamp (no timezone
            // designator) - convert to a proper UTC instant before doing any
            // arithmetic or exposing it as an ISO 8601 UTC string. `expires`
            // (validity end) is anchored on `created`, matching the source
            // website's own "Valid until" display.
            const created = parseNZNaiveDateTime(forecast.created);
            const validHours = validHoursOf(forecast.validPeriod);
            const expires = new Date(created.getTime() + validHours * 60 * 60 * 1000);

            // Use important information if available, otherwise fall back to rating description
            const description = forecast.importantInformation ? 
                forecast.importantInformation.replace(/<[^>]*>/g, '').trim() : 
                ratingDescription;

            return {
                location: `Region ${regionId}`,
                level: Math.max(0, maxRating), // Ensure non-negative
                levelText: this.getDangerLevelText(maxRating),
                description,
                start: created.toISOString(),
                expires: expires.toISOString(),
                url: `https://www.avalanche.net.nz/region/${regionId}`,
                validHours,
                forecast
            };

        } catch (error) {
            console.error(`Error fetching forecast ${regionId}:`, error);
            return null;
        }
    }

    private getDangerLevelText(rating: number): string {
        switch (rating) {
            case -2: return 'Insufficient Snow';
            case 0: return 'No Rating';
            case 1: return 'Low (1)';
            case 2: return 'Moderate (2)';
            case 3: return 'Considerable (3)';
            case 4: return 'High (4)';
            case 5: return 'Extreme (5)';
            default: return `Level ${rating}`;
        }
    }

    private calculatePolygonCentroid(coordinates: number[][][]): [number, number] {
        const points = coordinates[0];
        if (points.length < 3) {
            return [0, 0];
        }
        
        let area = 0;
        let cx = 0;
        let cy = 0;
        
        for (let i = 0; i < points.length - 1; i++) {
            const x0 = points[i][0];
            const y0 = points[i][1];
            const x1 = points[i + 1][0];
            const y1 = points[i + 1][1];
            
            const a = x0 * y1 - x1 * y0;
            area += a;
            cx += (x0 + x1) * a;
            cy += (y0 + y1) * a;
        }
        
        area *= 0.5;
        if (Math.abs(area) < 1e-10) {
            let x = 0, y = 0;
            for (const point of points) {
                x += point[0];
                y += point[1];
            }
            return [x / points.length, y / points.length];
        }
        
        cx /= (6 * area);
        cy /= (6 * area);
        
        return [cx, cy];
    }

    private validateCoordinates(lat: number, lon: number): [number, number] {
        if (lat < -90 || lat > 90) {
            if (lon >= -90 && lon <= 90) {
                return [lat, lon];
            }
        }
        
        if (lon < -180 || lon > 180) {
            if (lat >= -180 && lat <= 180) {
                return [lon, lat];
            }
        }
        
        return [lon, lat];
    }

    private parseDate(dateStr: string): string {
        try {
            // Try to parse various date formats
            const date = new Date(dateStr);
            if (!isNaN(date.getTime())) {
                return date.toISOString();
            }
            
            // Fallback for NZ date formats like "Monday 1st September 2025, 15:18"
            const nzMatch = dateStr.match(/(\w+)\s+(\d+)\w*\s+(\w+)\s+(\d{4}),\s*(\d{1,2}):(\d{2})/);
            if (nzMatch) {
                const [, , day, month, year, hour, minute] = nzMatch;
                const monthMap: Record<string, number> = {
                    'January': 0, 'February': 1, 'March': 2, 'April': 3,
                    'May': 4, 'June': 5, 'July': 6, 'August': 7,
                    'September': 8, 'October': 9, 'November': 10, 'December': 11
                };
                const monthNum = monthMap[month];
                if (monthNum !== undefined) {
                    const parsedDate = new Date(parseInt(year), monthNum, parseInt(day), parseInt(hour), parseInt(minute));
                    return parsedDate.toISOString();
                }
            }
            
            return new Date().toISOString();
        } catch {
            return new Date().toISOString();
        }
    }

    async control() {
        try {
            const env = await this.env(Env);
            console.log('ok - Starting avalanche data scraping');

            const features: RegionFeature[] = [];

            for (const regionId of VALID_REGIONS) {
                const regionInfo = await this.getRegionInfo(regionId, env.Timeout);
                const data = await this.getForecastData(regionId, env.Timeout);
                
                if (!data || !regionInfo) {
                    console.warn(`No data for region ${regionId}`);
                    continue;
                }

                const now = new Date();

                // Parse region geometry
                let polygonCoordinates: number[][][] | null = null;
                try {
                    const geometryData = JSON.parse(regionInfo.geometry);
                    if (geometryData.layers && geometryData.layers[0] && geometryData.layers[0].geometry) {
                        const geom = geometryData.layers[0].geometry;
                        if (geom.type === 'Polygon' && geom.coordinates) {
                            polygonCoordinates = geom.coordinates;
                        }
                    }
                } catch (error) {
                    console.warn(`Failed to parse geometry for region ${regionId}:`, error);
                }

                const color = AVALANCHE_COLORS[data.level] || AVALANCHE_COLORS[0];

                // issued/expires: raw UTC ISO strings unmodified (true source
                // values, never adjusted for CoT display purposes), plus NZ
                // local human-formatted equivalents.
                const issuedUTC = data.start;
                const issuedLocal = formatNZLocal(data.start, now);
                const expiresUTC = data.expires || undefined;
                const expiresLocal = data.expires ? formatNZLocal(data.expires, now) : undefined;

                const expiresDate = expiresUTC ? new Date(expiresUTC) : null;
                const expired = !!expiresDate && expiresDate.getTime() <= now.getTime();

                // CoT time = ETL run time. TAK Server unconditionally
                // overwrites the CoT `time` attribute with its own
                // ingestion-time on every submitted message
                // (SubmissionService.setServerTime()), so setting it to
                // anything else here has no effect once delivered - keep it
                // simple and just use `now`. CoT start = forecast issued
                // (created) time. CoT stale = forecast's true expiry time,
                // unless that's already in the past (the upstream forecast
                // can already be expired by the time we fetch it) - in that
                // case, step forward in 24h increments from the true expiry
                // so the value only changes once per day rather than on
                // every ETL run.
                const cotTime = now.toISOString();
                const cotStart = issuedUTC;
                const cotStale = expiresDate && !expired ?
                    expiresUTC as string :
                    extendPastExpiry(expiresDate ?? now, now).toISOString();

                const baseProperties: Record<string, unknown> = {
                    callsign: `Avalanche Risk: ${regionInfo.title} - ${data.levelText}`,
                    type: 'a-f-X-i-g-a',
                    time: cotTime,
                    start: cotStart,
                    stale: cotStale,
                    dangerLevel: data.level,
                    dangerLevelText: data.levelText,
                    region: regionInfo.title,
                    regionId: regionId,
                    description: data.description,
                    issuedUTC,
                    issuedLocal,
                    ...(expiresUTC ? { expiresUTC } : {}),
                    ...(expiresLocal ? { expiresLocal } : {}),
                    expired,
                    metadata: {
                        dangerLevel: data.level,
                        dangerLevelText: data.levelText,
                        region: regionInfo.title,
                        regionId: regionId,
                        description: data.description,
                        issuedUTC,
                        issuedLocal,
                        ...(expiresUTC ? { expiresUTC } : {}),
                        ...(expiresLocal ? { expiresLocal } : {}),
                        expired
                    },
                    remarks: [
                        `Avalanche Risk: ${regionInfo.title} - ${data.levelText}`,
                        `Location: ${regionInfo.title}`,
                        `Danger Level: ${data.levelText}`,
                        `Description: ${data.description}`,
                        `Issued (NZ): ${issuedLocal}`,
                        ...(expiresLocal ? [`Expires (NZ): ${expiresLocal}`] : []),
                        ...(expired ? ['Report has expired'] : []),
                        `Issued (UTC): ${issuedUTC}`,
                        ...(expiresUTC ? [`Expires (UTC): ${expiresUTC}`] : [])
                    ].join('\n'),
                    links: [{
                        uid: `avalanche-${regionId}`,
                        relation: 'r-u',
                        mime: 'text/html',
                        url: data.url,
                        remarks: 'Avalanche Forecast Details'
                    }]
                };

                const centerCoords = polygonCoordinates ?
                    this.calculatePolygonCentroid(polygonCoordinates) :
                    this.validateCoordinates(regionInfo.latitude, regionInfo.longitude);
                features.push(...buildRegionFeatures({
                    regionId,
                    level: data.level,
                    color,
                    url: data.url,
                    polygonCoordinates,
                    centerCoords,
                    baseProperties,
                    extensions: {
                        avalanche: buildAvalancheElement({
                            forecast: data.forecast,
                            regionId,
                            region: regionInfo.title,
                            level: data.level,
                            issued: issuedUTC,
                            expires: expiresUTC,
                            expired,
                            validHours: data.validHours,
                            url: data.url
                        })
                    }
                }));
                console.log(`Added avalanche data for ${regionInfo.title} (Level ${data.level}) with ${polygonCoordinates ? 'polygon' : 'point only'}`);
            }

            const fc = {
                type: 'FeatureCollection' as const,
                features
            };

            console.log(`ok - Generated ${features.length} avalanche forecast features`);

            await this.submit({ ...fc, schema: OUTPUT_SCHEMA_ID });
            console.log(`ok - submitted avalanche forecast data`);

        } catch (error) {
            console.error('Error in avalanche ETL:', error);
            throw error;
        }
    }
}

export async function handler(event: Event = {}) {
    return await internal(await Task.init(import.meta.url), event);
}

if (import.meta.url === `file://${process.argv[1]}`) {
    await local(await Task.init(import.meta.url), import.meta.url);
}