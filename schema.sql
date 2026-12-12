create table ledger (
  event_id bigint primary key check (event_id > 0),
  cents bigint not null check (cents > 0),
  sent_ms bigint not null,
  posted_at timestamptz not null default clock_timestamp()
);
create table settlement (
  singleton boolean primary key check (singleton),
  entries bigint not null default 0,
  total_cents bigint not null default 0
);
insert into settlement(singleton) values(true);
create table delivery (
  seq bigint generated always as identity primary key,
  event_id bigint not null references ledger,
  state_seen boolean not null,
  applied boolean not null,
  observed_at timestamptz not null default clock_timestamp()
);
create table fault_gate (event_id bigint primary key);

-- All durable effects live in one transaction. The function returns true
-- exactly once when a controller has explicitly armed the post-commit pause.
create function post_payment(eid bigint, amount bigint, sent bigint, seen boolean)
returns boolean language plpgsql as $$
declare fresh boolean;
begin
  insert into ledger(event_id,cents,sent_ms) values(eid,amount,sent)
  on conflict(event_id) do nothing;
  fresh := found;
  if fresh then
    update settlement set entries=entries+1, total_cents=total_cents+amount;
  elsif not exists(select 1 from ledger where event_id=eid and cents=amount) then
    raise exception 'Conflicting amount for event %',eid;
  end if;
  insert into delivery(event_id,state_seen,applied) values(eid,seen,fresh);
  delete from fault_gate where event_id=eid;
  return found;
end $$;
