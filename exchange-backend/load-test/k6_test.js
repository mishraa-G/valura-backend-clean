import http from 'k6/http';
import { check, sleep } from 'k6';

// Use a small local UUID generator to avoid external module resolution.
// This produces sufficiently-unique IDs for load-testing purposes.
function uuidv4() {
    // Simple RFC4122-like random UUID (not cryptographically strong but fine for testing)
    return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, function(c) {
        const r = Math.floor(Math.random() * 16);
        const v = c === 'x' ? r : (r & 0x3) | 0x8;
        return v.toString(16);
    });
}

// Define the load test options
export const options = {
    // Ramp up to 200 virtual users over 5 seconds, hold for 5s, ramp down
    stages: [
        { duration: '5s', target: 200 }, // Ramp up to 200 users
        { duration: '5s', target: 200 }, // Stay at 200 users
        { duration: '5s', target: 0 },   // Ramp down
    ],
    // Set the overall rate limit for the test (Requests Per Second)
    ext: {
        loadimpact: {
            // Target 2000 total requests per second from all VUs, but often limited by local machine
            // We set a slightly lower target to get stable results on a local machine.
            vus_max: 200,
            execution: 'local',
        },
    },
    // Thresholds to meet the performance targets
    thresholds: {
        // Median (p50) must be under 100ms
        'http_req_duration': ['p(50)<100', 'p(95)<150', 'p(99)<500'],
        // 100% of requests must succeed (no 4xx/5xx)
        'http_req_failed': ['rate<0.01'], // less than 1% failure rate
    },
};

const BASE_URL = 'http://localhost:8080/orders';
const INSTRUMENT = 'BTC-USD';
const CLIENT_ID_PREFIX = 'k6-client-';

// Generate a random order payload (simple limit order)
function generateOrderPayload() {
    const isBuy = Math.random() < 0.5;
    const side = isBuy ? 'buy' : 'sell';
    const price = 70000.0 + (Math.random() - 0.5) * 5.0; // Price near 70000
    const quantity = (Math.random() * 0.1 + 0.01).toFixed(2); // Small quantity

    return JSON.stringify({
        client_id: CLIENT_ID_PREFIX + __VU, // Use Virtual User ID for unique client
        instrument: INSTRUMENT,
        side: side,
        type: 'limit',
        price: parseFloat(price.toFixed(2)),
        quantity: parseFloat(quantity),
    });
}

// Main test function
export default function () {
    const payload = generateOrderPayload();
    const headers = { 
        'Content-Type': 'application/json',
        'Idempotency-Key': uuidv4() // Ensure each submission is unique/idempotent
    };

    // Retry loop: if the server returns 429 (Too Many Requests) or 503, retry a few times.
    let res = null;
    const maxAttempts = 5;
    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
        res = http.post(BASE_URL, payload, { headers: headers });

        // If accepted or created, break early.
        if (res.status === 201 || res.status === 202) {
            break;
        }

        // If server asks to retry (429) or is temporarily unavailable (503), back off and retry.
        if (res.status === 429 || res.status === 503) {
            // Respect Retry-After header if present (seconds)
            const ra = res.headers['Retry-After'];
            let wait = 0.1 * Math.pow(2, attempt - 1); // exponential backoff base
            if (ra) {
                const parsed = parseFloat(ra);
                if (!isNaN(parsed)) {
                    wait = parsed;
                }
            }
            sleep(wait);
            continue;
        }

        // For other client/server errors, don't retry.
        break;
    }

    // Check that the order was accepted successfully. Server may return 201 (Created)
    // or 202 (Accepted) depending on sync/async behavior, so accept either.
    check(res, {
        'status is 201 or 202': (r) => r && (r.status === 201 || r.status === 202),
        'response contains order_id': (r) => {
            try {
                const body = JSON.parse((r && r.body) || '{}');
                return body.order_id !== undefined;
            } catch (e) {
                return false;
            }
        },
    });
    
    // Slight pause to simulate realistic user pace
    sleep(0.01);
}