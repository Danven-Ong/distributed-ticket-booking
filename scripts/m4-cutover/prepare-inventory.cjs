'use strict';
// Offline preparation only. Never connects to a database or provider.
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
function parse(text) {
  return JSON.parse(text, (key, value, context) =>
    typeof value === 'number' && Number.isInteger(value) && !Number.isSafeInteger(value)
      ? JSON.rawJSON(context.source) : value);
}
function integer(value) { return BigInt(value && typeof value === 'object' ? value.rawJSON : value); }
function instant(value) {
  const match = /^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,6}))?(?:Z|\+00:00)$/.exec(value);
  if (!match) throw Error('Export must use UTC timestamps at PostgreSQL microsecond precision');
  const fraction = (match[2] || '').padEnd(6, '0');
  return match[1] + (fraction === '000000' ? '' : '.' + (fraction.endsWith('000') ? fraction.slice(0, 3) : fraction)) + 'Z';
}
function prepare(bookingText, paymentText) {
  const source = parse(bookingText), financial = parse(paymentText);
  if (source.schemaVersion !== 1 || source.kind !== 'booking' || financial.schemaVersion !== 1 || financial.kind !== 'payment') throw Error('Unsupported manifests');
  const tables = source.tables, payments = financial.tables;
  const required = ['catalog.event_occurrence','catalog.seat','booking.hold','booking.hold_seat','booking.seat_inventory','booking.checkout','booking.checkout_seat','booking.checkout_request','booking.payment_request','booking.confirmed_booking','booking.booked_seat','booking.cancellation','booking.cancellation_request'];
  for (const table of required) if (!Array.isArray(tables[table])) throw Error('Missing table: ' + table);
  for (const table of ['payment.checkout','payment.attempt','payment.command','payment.refund']) if (!Array.isArray(payments[table])) throw Error('Missing financial table: ' + table);
  if (tables['booking.payment_request'].some(r => r.phase !== 'DONE' || r.action_required || r.payment_attention) || payments['payment.attempt'].some(p => !['DECLINED','SUCCEEDED','REFUNDED'].includes(p.status) || p.action_required)) throw Error('Drain or explicitly resolve financial work before Inventory cutover');
  const digest = crypto.createHash('sha256').update(bookingText).digest('hex');
  const catalogs = tables['catalog.event_occurrence'].map(e => {
    const existing = (tables['catalog.publication'] || []).find(p => p.occurrence_id === e.id);
    let snapshot;
    if (existing) snapshot = existing.snapshot;
    else snapshot = JSON.stringify({occurrenceId:e.id,version:1,title:e.title,venue:e.venue,startsAt:instant(e.starts_at),currency:e.currency,maximumSeats:6,holdSeconds:300,
      seats:tables['catalog.seat'].filter(s=>s.occurrence_id===e.id).sort((a,b)=>a.id<b.id?-1:a.id>b.id?1:0).map(s=>({id:s.id,label:s.label,priceMinor:s.price_minor}))});
    const parsed = parse(snapshot), hash = crypto.createHash('sha256').update(snapshot).digest('hex');
    if (existing && existing.content_hash !== hash) throw Error('Catalog hash mismatch');
    return {occurrence_id:e.id,version:parsed.version,content_hash:hash,snapshot,message_id:existing?.message_id || crypto.randomUUID()};
  });
  const holds = tables['booking.hold'].map(h => {
    const publication = catalogs.find(c=>c.occurrence_id===h.occurrence_id);
    if (!publication) throw Error('Hold references missing occurrence');
    const booking = tables['booking.confirmed_booking'].find(b=>b.hold_id===h.id);
    const checkout = tables['booking.checkout'].find(c=>c.hold_id===h.id);
    const request = checkout && tables['booking.payment_request'].find(r=>r.id===checkout.current_request_id);
    const cancellation = booking && tables['booking.cancellation'].find(c=>c.booking_id===booking.id);
    if (booking && (!checkout || !request?.payment_id)) throw Error('Purchase financial identity missing');
    if (checkout) {
      const prices = tables['booking.checkout_seat'].filter(s=>s.checkout_id===checkout.id);
      if (prices.reduce((sum,p)=>sum+integer(p.price_minor),0n)!==integer(checkout.amount_minor)) throw Error('Historical purchase amount mismatch');
      if (request?.payment_id) {
        const payment = payments['payment.attempt'].find(p=>p.id===request.payment_id && p.checkout_id===checkout.id);
        const terms = payment && payments['payment.checkout'].find(p=>p.checkout_id===checkout.id && p.client_id===payment.client_id);
        if (!terms || integer(terms.amount_minor)!==integer(checkout.amount_minor) || terms.currency!==checkout.currency || instant(terms.hold_deadline)!==instant(checkout.deadline) || (payment.previous_payment_id||null)!==(request.previous_payment_id||null)) throw Error('Financial purchase binding mismatch');
      }
    }
    return {id:h.id,owner_id:h.owner_id,occurrence_id:h.occurrence_id,created_at:h.created_at,expires_at:h.expires_at,released_at:h.released_at,
      booking_id:booking?.id||null,checkout_id:booking?.checkout_id||null,payment_id:booking?request.payment_id:null,cancelled_at:cancellation?.cancelled_at||null,
      catalog_version:publication.version,content_hash:publication.content_hash};
  });
  const membership = tables['booking.hold_seat'].map(s=>{
    const checkout=tables['booking.checkout'].find(c=>c.hold_id===s.hold_id);
    const price=checkout?tables['booking.checkout_seat'].find(p=>p.checkout_id===checkout.id&&p.seat_id===s.seat_id):tables['catalog.seat'].find(p=>p.occurrence_id===s.occurrence_id&&p.id===s.seat_id);
    if(!price)throw Error('Hold purchase price or membership missing');return {...s,price_minor:price.price_minor};
  });
  for(const allocation of tables['booking.seat_inventory']){
    if(allocation.hold_id && (!membership.some(s=>s.hold_id===allocation.hold_id&&s.occurrence_id===allocation.occurrence_id&&s.seat_id===allocation.seat_id)||allocation.booking_id))throw Error('Invalid hold allocation');
    if(allocation.booking_id){const h=holds.find(h=>h.booking_id===allocation.booking_id);if(!h||h.cancelled_at||!membership.some(s=>s.hold_id===h.id&&s.occurrence_id===allocation.occurrence_id&&s.seat_id===allocation.seat_id))throw Error('Invalid purchase allocation');}
  }
  for(const h of holds.filter(h=>h.booking_id&&!h.cancelled_at))for(const seat of membership.filter(s=>s.hold_id===h.id))if(!tables['booking.seat_inventory'].some(a=>a.booking_id===h.booking_id&&a.occurrence_id===seat.occurrence_id&&a.seat_id===seat.seat_id))throw Error('Confirmed purchase lacks allocation');
  return {schemaVersion:1,sourceHash:digest,source,catalogs,holds,membership,allocations:tables['booking.seat_inventory']};
}
if(require.main===module){
 const [directory,output]=process.argv.slice(2);if(!directory||!output)throw Error('Usage: node prepare-inventory.cjs EXPORT_DIRECTORY PLAN_FILE');
 const plan=prepare(fs.readFileSync(path.join(directory,'booking.json'),'utf8'),fs.readFileSync(path.join(directory,'payment.json'),'utf8'));
 fs.writeFileSync(output,JSON.stringify(plan),{flag:'wx'});
 process.stdout.write('Prepared inactive Inventory import: '+plan.sourceHash+'\n');
}
module.exports={prepare,instant};
