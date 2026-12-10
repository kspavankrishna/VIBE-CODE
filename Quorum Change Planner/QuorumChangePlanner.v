module main

import os
import strings

const tool_name = 'QuorumChangePlanner'
const tool_version = '1.0.0'

const max_nodes = 20
const max_voters_limit = 15
const score_invalid = -1
const score_unbounded = 1 << 30
const exposure_weight = i64(1) << 20
const zone_weight = 64
const steps_weight = i64(64)
const default_max_states = 2000000

const exit_ok = 0
const exit_policy = 1
const exit_infeasible = 2
const exit_input = 3

const op_add_learner = 0
const op_promote = 1
const op_add_voter = 2
const op_remove_voter = 3
const op_remove_learner = 4
const op_count = 5
const op_names = ['add-learner', 'promote', 'add-voter', 'remove-voter', 'remove-learner']

const role_none = 0
const role_voter = 1
const role_learner = 2
const role_names = ['none', 'voter', 'learner']

struct Node {
	name string
	zone int
	up   bool
	now  int
	want int
	line int
}

struct Cluster {
mut:
	system           string = 'raft'
	learners         bool   = true
	max_voters       int    = 7
	max_learners     int    = 1
	leader           int    = -1
	leader_name      string
	data_gb          f64 = 10.0
	catchup_mb_s     f64 = 100.0
	step_seconds     i64 = 30
	transfer_seconds i64 = 10
	min_zone_tol     int
	min_node_tol     int
	nodes            []Node
	zones            []string
	warnings         []string
}

struct Safety {
	voters   int
	quorum   int
	avail    int
	node_tol int
	zone_tol int
	score    int
}

struct Move {
	op          int
	node        int
	src         u64
	next        u64
	secs        i64
	score       int
	transfer_to int = -1
	after       Safety
	transient   Safety
	has_trans   bool
}

struct OpRef {
	op   int
	node int
}

struct HeapItem {
	key   i64
	state u64
}

struct Prev {
	src u64
	mv  Move
}

struct Plan {
mut:
	moves    []Move
	secs     i64
	steps    int
	worst    Safety
	min_zone int
	min_node int
	explored int
}

struct SimResult {
	name       string
	ok         bool
	steps      int
	secs       i64
	worst      Safety
	worst_step int
	worst_desc string
	failure    string
}

struct Config {
mut:
	path         string
	json         bool
	max_states   int = default_max_states
	show_help    bool
	show_version bool
}

fn bit(i int) u32 {
	return u32(1) << u32(i)
}

fn popcount(x u32) int {
	mut v := x
	mut c := 0
	for v != 0 {
		v &= v - 1
		c++
	}
	return c
}

fn imin(a int, b int) int {
	return if a < b { a } else { b }
}

fn encode(voters u32, learners u32, pending bool) u64 {
	mut k := u64(voters) | (u64(learners) << 20)
	if pending {
		k |= u64(1) << 40
	}
	return k
}

fn key_voters(k u64) u32 {
	return u32(k & u64(0xFFFFF))
}

fn key_learners(k u64) u32 {
	return u32((k >> 20) & u64(0xFFFFF))
}

fn key_pending(k u64) bool {
	return ((k >> 40) & u64(1)) != 0
}

fn assess(c Cluster, voters u32, unavailable u32) Safety {
	n := popcount(voters)
	q := n / 2 + 1
	mut per_zone := []int{len: c.zones.len, init: 0}
	mut avail := 0
	for i, nd in c.nodes {
		if (voters & bit(i)) == 0 || (unavailable & bit(i)) != 0 || !nd.up {
			continue
		}
		avail++
		per_zone[nd.zone]++
	}
	if n == 0 || avail < q {
		return Safety{
			voters:   n
			quorum:   q
			avail:    avail
			node_tol: avail - q
			zone_tol: -1
			score:    score_invalid
		}
	}
	for a in 1 .. per_zone.len {
		mut b := a
		for b > 0 && per_zone[b - 1] < per_zone[b] {
			tmp := per_zone[b - 1]
			per_zone[b - 1] = per_zone[b]
			per_zone[b] = tmp
			b--
		}
	}
	mut remaining := avail
	mut zt := 0
	for cnt in per_zone {
		if cnt == 0 || remaining - cnt < q {
			break
		}
		remaining -= cnt
		zt++
	}
	return Safety{
		voters:   n
		quorum:   q
		avail:    avail
		node_tol: avail - q
		zone_tol: zt
		score:    zt * zone_weight + (avail - q)
	}
}

fn catchup_secs(c Cluster) i64 {
	if c.catchup_mb_s <= 0.0 {
		return 0
	}
	return i64(c.data_gb * 1024.0 / c.catchup_mb_s + 0.5)
}

fn pick_transfer(c Cluster, voters u32) int {
	for j, nd in c.nodes {
		if (voters & bit(j)) != 0 && nd.up && nd.want == role_voter {
			return j
		}
	}
	return -1
}

fn check_move(c Cluster, key u64, op int, i int, planner bool) !Move {
	voters := key_voters(key)
	learners := key_learners(key)
	pending := key_pending(key)
	b := bit(i)
	nd := c.nodes[i]
	member := ((voters | learners) & b) != 0
	before := assess(c, voters, 0)
	if op == op_add_learner {
		if !c.learners {
			return error('this system has no learner role')
		}
		if member {
			return error('${nd.name} is already a member')
		}
		if !nd.up {
			return error('${nd.name} is down and cannot replicate')
		}
		if popcount(learners) >= c.max_learners {
			return error('all ${c.max_learners} learner slots are in use')
		}
		return Move{
			op:    op
			node:  i
			src:   key
			next:  encode(voters, learners | b, pending)
			secs:  c.step_seconds
			score: before.score
			after: before
		}
	}
	if op == op_promote {
		if (learners & b) == 0 {
			return error('${nd.name} is not a learner')
		}
		if !nd.up {
			return error('${nd.name} is down and cannot be promoted')
		}
		if popcount(voters) >= c.max_voters {
			return error('voter count is already at max_voters ${c.max_voters}')
		}
		nv := voters | b
		after := assess(c, nv, 0)
		return Move{
			op:    op
			node:  i
			src:   key
			next:  encode(nv, learners & ~b, pending)
			secs:  c.step_seconds + catchup_secs(c)
			score: after.score
			after: after
		}
	}
	if op == op_add_voter {
		if c.learners {
			return error('this system uses learners: add ${nd.name} as a learner and promote it')
		}
		if member {
			return error('${nd.name} is already a member')
		}
		if !nd.up {
			return error('${nd.name} is down and cannot replicate')
		}
		if popcount(voters) >= c.max_voters {
			return error('voter count is already at max_voters ${c.max_voters}')
		}
		nv := voters | b
		trans := assess(c, nv, b)
		after := assess(c, nv, 0)
		return Move{
			op:        op
			node:      i
			src:       key
			next:      encode(nv, learners, pending)
			secs:      c.step_seconds + catchup_secs(c)
			score:     imin(trans.score, after.score)
			after:     after
			transient: trans
			has_trans: true
		}
	}
	if op == op_remove_voter {
		if (voters & b) == 0 {
			return error('${nd.name} is not a voter')
		}
		if planner && nd.want == role_voter {
			return error('${nd.name} is a target voter')
		}
		if popcount(voters) <= 1 {
			return error('cannot remove the last voter')
		}
		nv := voters & ~b
		mut secs := c.step_seconds
		mut transfer := -1
		mut still_pending := pending
		if pending && i == c.leader {
			transfer = pick_transfer(c, nv)
			if transfer < 0 {
				return error('${nd.name} leads and no healthy target voter is in the config to take over')
			}
			secs += c.transfer_seconds
			still_pending = false
		}
		after := assess(c, nv, 0)
		return Move{
			op:          op
			node:        i
			src:         key
			next:        encode(nv, learners, still_pending)
			secs:        secs
			score:       after.score
			transfer_to: transfer
			after:       after
		}
	}
	if op == op_remove_learner {
		if (learners & b) == 0 {
			return error('${nd.name} is not a learner')
		}
		if planner && nd.want == role_learner {
			return error('${nd.name} is a target learner')
		}
		return Move{
			op:    op
			node:  i
			src:   key
			next:  encode(voters, learners & ~b, pending)
			secs:  c.step_seconds
			score: before.score
			after: before
		}
	}
	return error('unknown operation ${op}')
}

fn meets(s Safety, min_zone int, min_node int) bool {
	return s.score >= 0 && s.zone_tol >= min_zone && s.node_tol >= min_node
}

fn moves_from(c Cluster, key u64, min_zone int, min_node int) []Move {
	mut out := []Move{}
	for i in 0 .. c.nodes.len {
		for op in 0 .. op_count {
			m := check_move(c, key, op, i, true) or { continue }
			if !meets(m.after, min_zone, min_node) {
				continue
			}
			if m.has_trans && !meets(m.transient, min_zone, min_node) {
				continue
			}
			out << m
		}
	}
	return out
}

fn heap_push(mut h []HeapItem, it HeapItem) {
	h << it
	mut i := h.len - 1
	for i > 0 {
		p := (i - 1) / 2
		if h[p].key <= h[i].key {
			break
		}
		tmp := h[p]
		h[p] = h[i]
		h[i] = tmp
		i = p
	}
}

fn heap_pop(mut h []HeapItem) HeapItem {
	top := h[0]
	last := h.pop()
	if h.len == 0 {
		return top
	}
	h[0] = last
	mut i := 0
	for {
		l := 2 * i + 1
		r := l + 1
		mut m := i
		if l < h.len && h[l].key < h[m].key {
			m = l
		}
		if r < h.len && h[r].key < h[m].key {
			m = r
		}
		if m == i {
			break
		}
		tmp := h[m]
		h[m] = h[i]
		h[i] = tmp
		i = m
	}
	return top
}

fn start_key(c Cluster) u64 {
	mut v := u32(0)
	mut l := u32(0)
	for i, nd in c.nodes {
		if nd.now == role_voter {
			v |= bit(i)
		} else if nd.now == role_learner {
			l |= bit(i)
		}
	}
	return encode(v, l, c.nodes[c.leader].want != role_voter)
}

fn goal_key(c Cluster) u64 {
	mut v := u32(0)
	mut l := u32(0)
	for i, nd in c.nodes {
		if nd.want == role_voter {
			v |= bit(i)
		} else if nd.want == role_learner {
			l |= bit(i)
		}
	}
	return encode(v, l, false)
}

fn widest_bottleneck(c Cluster, start u64, goal u64, min_zone int, min_node int, max_states int) !int {
	start_score := score_unbounded
	mut best := map[u64]int{}
	best[start] = start_score
	mut h := []HeapItem{}
	heap_push(mut h, HeapItem{ key: -i64(start_score), state: start })
	for h.len > 0 {
		it := heap_pop(mut h)
		cur := int(-it.key)
		known := best[it.state] or { -2 }
		if cur < known {
			continue
		}
		if it.state == goal {
			return cur
		}
		for m in moves_from(c, it.state, min_zone, min_node) {
			nb := imin(cur, m.score)
			old := best[m.next] or { -2 }
			if nb > old {
				if old == -2 && best.len >= max_states {
					return error('search passed --max-states ${max_states}; reduce spare nodes or raise the limit')
				}
				best[m.next] = nb
				heap_push(mut h, HeapItem{ key: -i64(nb), state: m.next })
			}
		}
	}
	return error('no reachable sequence of single member changes keeps quorum all the way to the target')
}

fn exposure(c Cluster, m Move, goal_score int) i64 {
	held := if m.has_trans { m.transient } else { assess(c, key_voters(m.src), 0) }
	deficit := goal_score - held.score
	if deficit <= 0 {
		return 0
	}
	return i64(deficit) * m.secs
}

fn fastest_plan(c Cluster, start u64, goal u64, floor int, min_zone int, min_node int, max_states int) !Plan {
	goal_score := assess(c, key_voters(goal), 0).score
	mut dist := map[u64]i64{}
	mut prev := map[u64]Prev{}
	dist[start] = 0
	mut h := []HeapItem{}
	heap_push(mut h, HeapItem{ key: 0, state: start })
	for h.len > 0 {
		it := heap_pop(mut h)
		known := dist[it.state] or { i64(-1) }
		if it.key > known {
			continue
		}
		if it.state == goal {
			break
		}
		for m in moves_from(c, it.state, min_zone, min_node) {
			if m.score < floor {
				continue
			}
			nk := it.key + exposure(c, m, goal_score) * exposure_weight + m.secs * steps_weight + 1
			old := dist[m.next] or { i64(-1) }
			if old < 0 || nk < old {
				if old < 0 && dist.len >= max_states {
					return error('search passed --max-states ${max_states}; reduce spare nodes or raise the limit')
				}
				dist[m.next] = nk
				prev[m.next] = Prev{
					src: it.state
					mv:  m
				}
				heap_push(mut h, HeapItem{ key: nk, state: m.next })
			}
		}
	}
	if goal !in dist {
		return error('internal: bottleneck ${floor} was reachable but no plan was rebuilt')
	}
	mut rev := []Move{}
	mut cur := goal
	for cur != start {
		p := prev[cur] or { return error('internal: broken predecessor chain') }
		rev << p.mv
		cur = p.src
	}
	mut plan := Plan{
		explored: dist.len
	}
	mut worst := Safety{
		score: score_unbounded
	}
	plan.min_zone = score_unbounded
	plan.min_node = score_unbounded
	for idx := rev.len - 1; idx >= 0; idx-- {
		m := rev[idx]
		plan.moves << m
		plan.secs += m.secs
		plan.steps++
		if m.transfer_to >= 0 {
			plan.steps++
		}
		for s in [m.after, m.transient] {
			if s.voters == 0 {
				continue
			}
			if s.score < worst.score {
				worst = s
			}
			if s.zone_tol < plan.min_zone {
				plan.min_zone = s.zone_tol
			}
			if s.node_tol < plan.min_node {
				plan.min_node = s.node_tol
			}
		}
	}
	if rev.len == 0 {
		worst = assess(c, key_voters(start), 0)
		plan.min_zone = worst.zone_tol
		plan.min_node = worst.node_tol
	}
	plan.worst = worst
	return plan
}

fn search(c Cluster, start u64, goal u64, min_zone int, min_node int, max_states int) !Plan {
	floor := widest_bottleneck(c, start, goal, min_zone, min_node, max_states)!
	return fastest_plan(c, start, goal, floor, min_zone, min_node, max_states)!
}

fn baseline_ops(c Cluster, kind string) []OpRef {
	mut learner_drops := []OpRef{}
	mut adds := [][]OpRef{}
	mut removes := []OpRef{}
	mut learner_adds := []OpRef{}
	for i, nd in c.nodes {
		if nd.now == role_learner && nd.want == role_none {
			learner_drops << OpRef{ op: op_remove_learner, node: i }
		}
		if nd.want == role_voter && nd.now != role_voter {
			if nd.now == role_learner {
				adds << [OpRef{ op: op_promote, node: i }]
			} else if c.learners {
				adds << [OpRef{ op: op_add_learner, node: i }, OpRef{ op: op_promote, node: i }]
			} else {
				adds << [OpRef{ op: op_add_voter, node: i }]
			}
		}
		if nd.now == role_voter && nd.want != role_voter {
			removes << OpRef{ op: op_remove_voter, node: i }
		}
		if nd.want == role_learner && nd.now != role_learner {
			learner_adds << OpRef{ op: op_add_learner, node: i }
		}
	}
	mut out := []OpRef{}
	out << learner_drops
	if kind == 'add then remove' {
		for g in adds {
			out << g
		}
		out << removes
	} else if kind == 'remove then add' {
		out << removes
		for g in adds {
			out << g
		}
	} else {
		n := if adds.len > removes.len { adds.len } else { removes.len }
		for k in 0 .. n {
			if k < adds.len {
				out << adds[k]
			}
			if k < removes.len {
				out << removes[k]
			}
		}
	}
	out << learner_adds
	return out
}

fn simulate(c Cluster, start u64, goal u64, kind string) SimResult {
	ops := baseline_ops(c, kind)
	mut key := start
	mut worst := Safety{
		score: score_unbounded
	}
	if ops.len == 0 {
		worst = assess(c, key_voters(start), 0)
	}
	mut worst_step := 0
	mut worst_desc := 'start'
	mut secs := i64(0)
	for idx, o in ops {
		name := c.nodes[o.node].name
		m := check_move(c, key, o.op, o.node, false) or {
			return SimResult{
				name:    kind
				ok:      false
				steps:   idx
				failure: 'blocked at step ${idx + 1} (${op_names[o.op]} ${name}): ${err.msg()}'
			}
		}
		if m.score < 0 {
			s := if m.has_trans && m.transient.score < 0 { m.transient } else { m.after }
			return SimResult{
				name:    kind
				ok:      false
				steps:   idx
				failure: 'loses quorum at step ${idx + 1} (${op_names[o.op]} ${name}): ${s.avail} of ${s.voters} voters reachable, quorum needs ${s.quorum}'
			}
		}
		for s in [m.after, m.transient] {
			if s.voters > 0 && s.score < worst.score {
				worst = s
				worst_step = idx + 1
				worst_desc = '${op_names[o.op]} ${name}'
			}
		}
		secs += m.secs
		key = m.next
	}
	if key != goal {
		return SimResult{
			name:    kind
			ok:      false
			steps:   ops.len
			failure: 'does not reach the target configuration'
		}
	}
	return SimResult{
		name:       kind
		ok:         true
		steps:      ops.len
		secs:       secs
		worst:      worst
		worst_step: worst_step
		worst_desc: worst_desc
	}
}

fn diagnose(c Cluster, start u64) []string {
	mut out := []string{}
	s := assess(c, key_voters(start), 0)
	if s.score < 0 {
		out << 'the cluster has no quorum right now (${s.avail} of ${s.voters} voters up, quorum ${s.quorum}). No membership change can commit. Restore from snapshot or force a new cluster first.'
		return out
	}
	for nd in c.nodes {
		if !nd.up && nd.want != role_none && nd.want != nd.now {
			out << '${nd.name} is down but must become a ${role_names[nd.want]}. A down node cannot replicate the log.'
		}
	}
	if c.learners && c.max_learners == 0 {
		for nd in c.nodes {
			if nd.want == role_voter && nd.now == role_none {
				out << 'max_learners is 0 but ${nd.name} must be added. Raise max_learners or set learners off.'
				break
			}
		}
	}
	if out.len == 0 {
		out << 'every route to the target passes through a configuration without quorum. Bring a down voter back, add a healthy spare node line or raise max_voters for headroom.'
	}
	return out
}

fn is_name_char(ch u8) bool {
	if (ch >= `a` && ch <= `z`) || (ch >= `A` && ch <= `Z`) || (ch >= `0` && ch <= `9`) {
		return true
	}
	return ch == `-` || ch == `_` || ch == `.` || ch == `:`
}

fn parse_uint(s string, what string, line int) !int {
	if s.len == 0 || s.len > 9 {
		return error('line ${line}: ${what} must be a whole number, got "${s}"')
	}
	mut v := 0
	for ch in s {
		if ch < `0` || ch > `9` {
			return error('line ${line}: ${what} must be a whole number, got "${s}"')
		}
		v = v * 10 + int(ch - `0`)
	}
	return v
}

fn parse_dec(s string, what string, line int) !f64 {
	mut whole := 0.0
	mut frac := 0.0
	mut scale := 1.0
	mut seen_dot := false
	mut digits := 0
	for ch in s {
		if ch == `.` {
			if seen_dot {
				return error('line ${line}: ${what} must be a number, got "${s}"')
			}
			seen_dot = true
			continue
		}
		if ch < `0` || ch > `9` {
			return error('line ${line}: ${what} must be a number, got "${s}"')
		}
		digits++
		if seen_dot {
			scale /= 10.0
			frac += f64(ch - `0`) * scale
		} else {
			whole = whole * 10.0 + f64(ch - `0`)
		}
	}
	if digits == 0 || digits > 15 {
		return error('line ${line}: ${what} must be a number, got "${s}"')
	}
	return whole + frac
}

fn parse_role(s string, what string, line int) !int {
	if s == 'none' || s == '-' {
		return role_none
	}
	if s == 'voter' {
		return role_voter
	}
	if s == 'learner' || s == 'nonvoter' || s == 'observer' {
		return role_learner
	}
	return error('line ${line}: ${what} must be voter, learner or none, got "${s}"')
}

fn parse_bool(s string, what string, line int) !bool {
	if s == 'on' || s == 'true' || s == 'yes' {
		return true
	}
	if s == 'off' || s == 'false' || s == 'no' {
		return false
	}
	return error('line ${line}: ${what} must be on or off, got "${s}"')
}

fn zone_index(mut c Cluster, z string) int {
	for i, name in c.zones {
		if name == z {
			return i
		}
	}
	c.zones << z
	return c.zones.len - 1
}

fn parse_node(mut c Cluster, fields []string, line int) ! {
	if fields.len < 2 {
		return error('line ${line}: node needs a name')
	}
	name := fields[1]
	for ch in name {
		if !is_name_char(ch) {
			return error('line ${line}: node name "${name}" may only use letters, digits and - _ . :')
		}
	}
	for nd in c.nodes {
		if nd.name == name {
			return error('line ${line}: node ${name} already defined on line ${nd.line}')
		}
	}
	mut zone := ''
	mut up := true
	mut now := role_none
	mut want := role_none
	for f in fields[2..] {
		if !f.contains('=') {
			return error('line ${line}: expected key=value, got "${f}"')
		}
		k := f.all_before('=')
		v := f.all_after('=')
		match k {
			'zone' {
				if v.len == 0 {
					return error('line ${line}: zone is empty')
				}
				zone = v
			}
			'status' {
				if v == 'up' || v == 'healthy' {
					up = true
				} else if v == 'down' || v == 'unhealthy' {
					up = false
				} else {
					return error('line ${line}: status must be up or down, got "${v}"')
				}
			}
			'now' {
				now = parse_role(v, 'now', line)!
			}
			'want' {
				want = parse_role(v, 'want', line)!
			}
			else {
				return error('line ${line}: unknown node attribute "${k}"')
			}
		}
	}
	if zone == '' {
		return error('line ${line}: node ${name} needs zone=...')
	}
	if c.nodes.len >= max_nodes {
		return error('line ${line}: at most ${max_nodes} nodes are supported')
	}
	z := zone_index(mut c, zone)
	c.nodes << Node{
		name: name
		zone: z
		up:   up
		now:  now
		want: want
		line: line
	}
}

fn parse_cluster(lines []string) !Cluster {
	mut c := Cluster{}
	mut seen := []string{}
	for idx, raw in lines {
		line := idx + 1
		text := if raw.contains('#') { raw.all_before('#') } else { raw }
		fields := text.fields()
		if fields.len == 0 {
			continue
		}
		key := fields[0]
		if key == 'node' {
			parse_node(mut c, fields, line)!
			continue
		}
		if fields.len != 2 {
			return error('line ${line}: expected "${key} <value>"')
		}
		if key in seen {
			return error('line ${line}: ${key} is set twice')
		}
		seen << key
		val := fields[1]
		match key {
			'system' { c.system = val }
			'learners' { c.learners = parse_bool(val, key, line)! }
			'max_voters' { c.max_voters = parse_uint(val, key, line)! }
			'max_learners' { c.max_learners = parse_uint(val, key, line)! }
			'leader' { c.leader_name = val }
			'data_gb' { c.data_gb = parse_dec(val, key, line)! }
			'catchup_mb_per_s' { c.catchup_mb_s = parse_dec(val, key, line)! }
			'step_seconds' { c.step_seconds = i64(parse_uint(val, key, line)!) }
			'transfer_seconds' { c.transfer_seconds = i64(parse_uint(val, key, line)!) }
			'min_zone_tolerance' { c.min_zone_tol = parse_uint(val, key, line)! }
			'min_node_tolerance' { c.min_node_tol = parse_uint(val, key, line)! }
			else { return error('line ${line}: unknown setting "${key}"') }
		}
	}
	validate(mut c)!
	return c
}

fn validate(mut c Cluster) ! {
	if c.nodes.len == 0 {
		return error('no node lines found')
	}
	if c.max_voters < 1 || c.max_voters > max_voters_limit {
		return error('max_voters must be between 1 and ${max_voters_limit}')
	}
	if c.max_learners > max_nodes {
		return error('max_learners must be at most ${max_nodes}')
	}
	if c.leader_name == '' {
		return error('leader is required: removing the leader needs a transfer step, so the planner must know who leads')
	}
	for i, nd in c.nodes {
		if nd.name == c.leader_name {
			c.leader = i
		}
	}
	if c.leader < 0 {
		return error('leader ${c.leader_name} is not a node line')
	}
	ld := c.nodes[c.leader]
	if ld.now != role_voter || !ld.up {
		return error('leader ${ld.name} must be an up voter')
	}
	mut cur_voters := 0
	mut cur_learners := 0
	mut tgt_voters := 0
	mut tgt_learners := 0
	for nd in c.nodes {
		if !c.learners && (nd.now == role_learner || nd.want == role_learner) {
			return error('line ${nd.line}: ${nd.name} uses the learner role but learners is off')
		}
		if nd.now == role_voter {
			cur_voters++
		}
		if nd.now == role_learner {
			cur_learners++
		}
		if nd.want == role_voter {
			tgt_voters++
		}
		if nd.want == role_learner {
			tgt_learners++
		}
	}
	if tgt_voters == 0 {
		return error('no node has want=voter, so the target cluster would have no voters')
	}
	if tgt_voters > c.max_voters {
		return error('target has ${tgt_voters} voters but max_voters is ${c.max_voters}')
	}
	if tgt_learners > c.max_learners {
		return error('target has ${tgt_learners} learners but max_learners is ${c.max_learners}')
	}
	if cur_voters > c.max_voters {
		c.warnings << 'the cluster already has ${cur_voters} voters, above max_voters ${c.max_voters}. No promotion is possible until it shrinks.'
	}
	if cur_learners > c.max_learners {
		c.warnings << 'the cluster already has ${cur_learners} learners, above max_learners ${c.max_learners}.'
	}
	if tgt_voters % 2 == 0 {
		c.warnings << 'the target has ${tgt_voters} voters. An even count needs a larger quorum and tolerates no more failures than ${tgt_voters - 1}.'
	}
	goal := goal_key(c)
	gs := assess(c, key_voters(goal), 0)
	mut tz := []int{}
	for nd in c.nodes {
		if nd.want == role_voter && nd.zone !in tz {
			tz << nd.zone
		}
	}
	if gs.score >= 0 && gs.zone_tol < c.min_zone_tol {
		c.warnings << 'the target itself survives only ${gs.zone_tol} zone loss across ${tz.len} zones, below min_zone_tolerance ${c.min_zone_tol}. No plan can meet the floor.'
	}
	if gs.score >= 0 && gs.node_tol < c.min_node_tol {
		c.warnings << 'the target itself survives only ${gs.node_tol} node loss, below min_node_tolerance ${c.min_node_tol}.'
	}
	if c.catchup_mb_s <= 0.0 {
		c.warnings << 'catchup_mb_per_s is 0, so promotion wait time is not estimated.'
	}
}

fn fmt_secs(s i64) string {
	h := s / 3600
	m := (s % 3600) / 60
	sec := s % 60
	if h > 0 {
		return '${h}h${m:02}m${sec:02}s'
	}
	return '${m}m${sec:02}s'
}

fn jstr(s string) string {
	mut sb := strings.new_builder(s.len + 2)
	sb.write_u8(`"`)
	for ch in s {
		if ch == `"` {
			sb.write_string('\\"')
		} else if ch == `\\` {
			sb.write_string('\\\\')
		} else if ch < 0x20 {
			sb.write_string('\\u00${ch:02x}')
		} else {
			sb.write_u8(ch)
		}
	}
	sb.write_u8(`"`)
	return sb.str()
}

fn safety_json(s Safety) string {
	return '{"voters":${s.voters},"quorum":${s.quorum},"available":${s.avail},"node_tolerance":${s.node_tol},"zone_tolerance":${s.zone_tol}}'
}

fn tol_text(s Safety) string {
	n := if s.node_tol == 1 { 'node' } else { 'nodes' }
	z := if s.zone_tol == 1 { 'zone' } else { 'zones' }
	return 'survives ${s.node_tol} ${n}, ${s.zone_tol} ${z}'
}

fn policy_pass(c Cluster, p Plan) bool {
	return p.min_zone >= c.min_zone_tol && p.min_node >= c.min_node_tol
}

fn render_text(c Cluster, start Safety, plan Plan, sims []SimResult) string {
	mut sb := strings.new_builder(4096)
	cur := key_voters(start_key(c))
	tgt := key_voters(goal_key(c))
	sb.writeln('${tool_name} ${tool_version}  system ${c.system}')
	lmode := if c.learners { 'on' } else { 'off' }
	sb.writeln('voters ${popcount(cur)} -> ${popcount(tgt)}  zones ${c.zones.len}  learners ${lmode}  max_learners ${c.max_learners}  max_voters ${c.max_voters}')
	sb.writeln('start: ${start.avail} of ${start.voters} voters up, quorum ${start.quorum}, ${tol_text(start)}')
	sb.writeln('')
	sb.writeln('plan: ${plan.steps} steps, about ${fmt_secs(plan.secs)}, worst point ${tol_text(plan.worst)}')
	sb.writeln('  #  action           node            zone            voters quorum avail nodes zones  elapsed')
	mut n := 0
	mut elapsed := i64(0)
	for m in plan.moves {
		if m.transfer_to >= 0 {
			n++
			t := c.nodes[m.transfer_to]
			before := assess(c, key_voters(m.src), 0)
			tzone := c.zones[t.zone]
			label := 'transfer-leader'
			tname := t.name
			sb.writeln('${n:3}  ${label:-16} ${tname:-15} ${tzone:-15} ${before.voters:6} ${before.quorum:6} ${before.avail:5} ${before.node_tol:5} ${before.zone_tol:5}  ${fmt_secs(elapsed + c.transfer_seconds)}')
		}
		n++
		elapsed += m.secs
		nd := c.nodes[m.node]
		a := m.after
		opn := op_names[m.op]
		nzone := c.zones[nd.zone]
		nname := nd.name
		sb.writeln('${n:3}  ${opn:-16} ${nname:-15} ${nzone:-15} ${a.voters:6} ${a.quorum:6} ${a.avail:5} ${a.node_tol:5} ${a.zone_tol:5}  ${fmt_secs(elapsed)}')
		if m.has_trans {
			sb.writeln('     while ${nd.name} catches up: ${tol_text(m.transient)}')
		}
	}
	sb.writeln('')
	sb.writeln('baselines (what an operator would do by hand):')
	for s in sims {
		sname := s.name
		if s.ok {
			sb.writeln('  ${sname:-16} ${s.steps} steps, worst point ${tol_text(s.worst)} at step ${s.worst_step} (${s.worst_desc})')
		} else {
			sb.writeln('  ${sname:-16} ${s.failure}')
		}
	}
	sb.writeln('')
	verdict := if policy_pass(c, plan) { 'PASS' } else { 'FAIL' }
	sb.writeln('policy: min_zone_tolerance ${c.min_zone_tol}, min_node_tolerance ${c.min_node_tol}; plan holds at least ${plan.min_zone} zones and ${plan.min_node} nodes: ${verdict}')
	if !policy_pass(c, plan) {
		sb.writeln('        no one change at a time ordering meets both floors from here. The plan above is the')
		sb.writeln('        safest one that exists. Meeting the floor needs a spare node, another zone or a new target.')
	}
	sb.writeln('searched ${plan.explored} configurations')
	if c.warnings.len > 0 {
		sb.writeln('')
		sb.writeln('warnings:')
		for w in c.warnings {
			sb.writeln('  - ${w}')
		}
	}
	return sb.str()
}

fn render_json(c Cluster, start Safety, plan Plan, sims []SimResult) string {
	mut sb := strings.new_builder(4096)
	sb.write_string('{"tool":${jstr(tool_name)},"version":${jstr(tool_version)},"system":${jstr(c.system)}')
	sb.write_string(',"feasible":true,"policy_pass":${policy_pass(c, plan)}')
	sb.write_string(',"start":${safety_json(start)}')
	sb.write_string(',"plan":{"steps":${plan.steps},"seconds":${plan.secs},"min_zone_tolerance":${plan.min_zone},"min_node_tolerance":${plan.min_node},"worst":${safety_json(plan.worst)},"explored":${plan.explored},"actions":[')
	mut first := true
	for m in plan.moves {
		if m.transfer_to >= 0 {
			t := c.nodes[m.transfer_to]
			if !first {
				sb.write_string(',')
			}
			first = false
			sb.write_string('{"action":"transfer-leader","node":${jstr(t.name)},"zone":${jstr(c.zones[t.zone])},"from":${jstr(c.nodes[c.leader].name)}}')
		}
		nd := c.nodes[m.node]
		if !first {
			sb.write_string(',')
		}
		first = false
		sb.write_string('{"action":${jstr(op_names[m.op])},"node":${jstr(nd.name)},"zone":${jstr(c.zones[nd.zone])},"seconds":${m.secs},"after":${safety_json(m.after)}')
		if m.has_trans {
			sb.write_string(',"while_catching_up":${safety_json(m.transient)}')
		}
		sb.write_string('}')
	}
	sb.write_string(']},"baselines":[')
	for i, s in sims {
		if i > 0 {
			sb.write_string(',')
		}
		sb.write_string('{"name":${jstr(s.name)},"ok":${s.ok},"steps":${s.steps}')
		if s.ok {
			sb.write_string(',"seconds":${s.secs},"worst":${safety_json(s.worst)},"worst_step":${s.worst_step}')
		} else {
			sb.write_string(',"failure":${jstr(s.failure)}')
		}
		sb.write_string('}')
	}
	sb.write_string('],"warnings":[')
	for i, w in c.warnings {
		if i > 0 {
			sb.write_string(',')
		}
		sb.write_string(jstr(w))
	}
	sb.write_string(']}')
	return sb.str()
}

fn render_infeasible(c Cluster, reason string, notes []string, as_json bool) string {
	if as_json {
		mut parts := []string{}
		for nt in notes {
			parts << jstr(nt)
		}
		mut ws := []string{}
		for w in c.warnings {
			ws << jstr(w)
		}
		return '{"tool":${jstr(tool_name)},"version":${jstr(tool_version)},"system":${jstr(c.system)},"feasible":false,"reason":${jstr(reason)},"causes":[${parts.join(',')}],"warnings":[${ws.join(',')}]}'
	}
	mut sb := strings.new_builder(1024)
	sb.writeln('${tool_name} ${tool_version}  system ${c.system}')
	sb.writeln('no safe plan: ${reason}')
	for nt in notes {
		sb.writeln('  - ${nt}')
	}
	for w in c.warnings {
		sb.writeln('  warning: ${w}')
	}
	return sb.str()
}

fn usage() string {
	return 'usage: ${tool_name} [--json] [--max-states N] <cluster.conf>

Plans a Raft membership change (etcd, Consul, KRaft, any single server change
Raft) one member at a time so every intermediate configuration keeps quorum and
keeps as much zone and node failure tolerance as the target allows.

exit codes: 0 plan meets policy, 1 plan exists but breaks a tolerance floor,
2 no safe plan exists, 3 bad input or arguments'
}

fn parse_args(args []string) !Config {
	mut cfg := Config{}
	mut i := 0
	for i < args.len {
		a := args[i]
		if a == '-h' || a == '--help' {
			cfg.show_help = true
		} else if a == '--version' {
			cfg.show_version = true
		} else if a == '--json' {
			cfg.json = true
		} else if a == '--max-states' || a.starts_with('--max-states=') {
			mut val := ''
			if a.contains('=') {
				val = a.all_after('=')
			} else {
				if i + 1 >= args.len {
					return error('--max-states needs a value')
				}
				i++
				val = args[i]
			}
			cfg.max_states = parse_uint(val, '--max-states', 0)!
			if cfg.max_states < 1 {
				return error('--max-states must be at least 1')
			}
		} else if a.starts_with('-') {
			return error('unknown flag ${a}')
		} else {
			if cfg.path != '' {
				return error('only one cluster file is accepted')
			}
			cfg.path = a
		}
		i++
	}
	return cfg
}

fn main() {
	cfg := parse_args(os.args[1..]) or {
		eprintln('${tool_name}: ${err.msg()}')
		eprintln(usage())
		exit(exit_input)
	}
	if cfg.show_help {
		println(usage())
		return
	}
	if cfg.show_version {
		println('${tool_name} ${tool_version}')
		return
	}
	if cfg.path == '' {
		eprintln(usage())
		exit(exit_input)
	}
	lines := os.read_lines(cfg.path) or {
		eprintln('${tool_name}: cannot read ${cfg.path}: ${err.msg()}')
		exit(exit_input)
	}
	c := parse_cluster(lines) or {
		eprintln('${tool_name}: ${cfg.path}: ${err.msg()}')
		exit(exit_input)
	}
	start := start_key(c)
	goal := goal_key(c)
	start_safety := assess(c, key_voters(start), 0)
	if start_safety.score < 0 {
		println(render_infeasible(c, 'the starting configuration has no quorum', diagnose(c, start),
			cfg.json))
		exit(exit_infeasible)
	}
	mut plan := search(c, start, goal, c.min_zone_tol, c.min_node_tol, cfg.max_states) or {
		Plan{
			steps: -1
		}
	}
	if plan.steps < 0 {
		plan = search(c, start, goal, 0, 0, cfg.max_states) or {
			println(render_infeasible(c, err.msg(), diagnose(c, start), cfg.json))
			exit(exit_infeasible)
		}
	}
	mut sims := []SimResult{}
	for kind in ['add then remove', 'remove then add', 'one for one'] {
		sims << simulate(c, start, goal, kind)
	}
	if cfg.json {
		println(render_json(c, start_safety, plan, sims))
	} else {
		print(render_text(c, start_safety, plan, sims))
	}
	if !policy_pass(c, plan) {
		exit(exit_policy)
	}
	exit(exit_ok)
}
