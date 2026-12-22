// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
// -------------------------------------------------------------------------------------------------

//! OTO/OCO/OUO exposure aggregation and verified exit intent identification.

use ahash::AHashMap;
use nautilus_common::cache::Cache;
use nautilus_model::{
    enums::{ContingencyType, OrderSide, OrderStatus, OrderType, PositionSide},
    identifiers::{AccountId, ClientOrderId, InstrumentId},
    orders::{Order, OrderAny},
};
use rust_decimal::Decimal;

use crate::{
    engine::RustPlanGateEngine,
    models::{CANONICAL_EXIT_INTENTS, CANONICAL_EXIT_TAGS, RustPlanItemEnvelope},
};

const EXIT_INTENT_PARAM_KEYS: [&str; 3] = ["intent", "order_intent", "position_intent"];
const TAKE_PROFIT_VALUES: [&str; 2] = ["TAKE_PROFIT", "TP"];
const SAFE_EXIT_CACHE_PREFIX: &str = "__nautilus_safe_exit__";

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct BatchSiblingScope<'a> {
    pub exclude_cids: &'a [ClientOrderId],
    pub extra_orders: &'a [&'a OrderAny],
    pub extra_siblings: &'a [(&'a OrderAny, Decimal)],
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct BatchOrderSet<'a> {
    pub orders: &'a [OrderAny],
    pub batch_cids: &'a [ClientOrderId],
}

pub(crate) fn normalize_symbol(instrument_id: &InstrumentId) -> String {
    instrument_id.symbol.as_str().trim().to_ascii_uppercase()
}

pub(crate) fn is_stop_order_type(order_type: OrderType) -> bool {
    matches!(
        order_type,
        OrderType::StopMarket
            | OrderType::StopLimit
            | OrderType::TrailingStopMarket
            | OrderType::TrailingStopLimit
    )
}

pub(crate) fn is_effective_take_profit(order: &OrderAny) -> bool {
    !matches!(order.order_type(), OrderType::StopMarket | OrderType::StopLimit)
        && has_param_or_tag_in(order, &TAKE_PROFIT_VALUES, &TAKE_PROFIT_VALUES)
}

pub(crate) fn is_opposite_to_plan_side(
    plan_item: Option<&RustPlanItemEnvelope>,
    order_side: OrderSide,
) -> bool {
    match plan_item {
        None => true,
        Some(item) if item.side.eq_ignore_ascii_case("LONG") => order_side == OrderSide::Sell,
        Some(item) if item.side.eq_ignore_ascii_case("SHORT") => order_side == OrderSide::Buy,
        Some(_) => false,
    }
}

pub(crate) fn expected_plan_entry_side(plan_item: &RustPlanItemEnvelope) -> Option<OrderSide> {
    if plan_item.side.eq_ignore_ascii_case("LONG") {
        Some(OrderSide::Buy)
    } else if plan_item.side.eq_ignore_ascii_case("SHORT") {
        Some(OrderSide::Sell)
    } else {
        None
    }
}

pub(crate) fn resolve_order_account_id(cache: &Cache, order: &OrderAny) -> Option<AccountId> {
    order.account_id().or_else(|| cache.account_for_venue(&order.instrument_id().venue).map(|a| a.id()))
}

pub(crate) fn open_opposite_pos_qty(
    cache: &Cache,
    instrument_id: &InstrumentId,
    order_side: OrderSide,
    account_id: Option<&AccountId>,
) -> Decimal {
    cache
        .positions_open(None, Some(instrument_id), None, account_id, None)
        .into_iter()
        .filter(|pos| {
            matches!(
                (order_side, pos.side),
                (OrderSide::Sell, PositionSide::Long) | (OrderSide::Buy, PositionSide::Short)
            )
        })
        .map(|pos| pos.quantity.as_decimal())
        .sum()
}

pub(crate) fn same_instrument_or_symbol(a: &InstrumentId, b: &InstrumentId) -> bool {
    a == b || (a.venue == b.venue && normalize_symbol(a) == normalize_symbol(b))
}

pub(crate) fn is_mutually_oco_or_ouo_linked(a: &OrderAny, b: &OrderAny) -> bool {
    if a.client_order_id() == b.client_order_id() {
        return false;
    }
    let same_contingency = matches!(
        (a.contingency_type(), b.contingency_type()),
        (Some(ContingencyType::Oco), Some(ContingencyType::Oco))
            | (Some(ContingencyType::Ouo), Some(ContingencyType::Ouo))
    );
    if !same_contingency {
        return false;
    }
    let a_links_b = a.linked_order_ids().is_some_and(|ids| ids.contains(&b.client_order_id()));
    let b_links_a = b.linked_order_ids().is_some_and(|ids| ids.contains(&a.client_order_id()));
    a_links_b && b_links_a
}

pub(crate) fn is_oto_child_of(child: &OrderAny, parent: &OrderAny) -> bool {
    child.parent_order_id() == Some(parent.client_order_id())
        && parent.contingency_type() == Some(ContingencyType::Oto)
        && parent.linked_order_ids().is_some_and(|ids| ids.contains(&child.client_order_id()))
}

pub(crate) fn get_param_str<'a, I, K, V>(params: I, key: &str) -> Option<&'a str>
where
    I: IntoIterator<Item = (&'a K, &'a V)>,
    K: AsRef<str> + 'a,
    V: AsRef<str> + 'a,
{
    params.into_iter().find(|(k, _)| k.as_ref() == key).map(|(_, v)| v.as_ref())
}

fn has_param_or_tag_in(order: &OrderAny, param_targets: &[&str], tag_targets: &[&str]) -> bool {
    let param_match = order.exec_algorithm_params().is_some_and(|params| {
        EXIT_INTENT_PARAM_KEYS.iter().any(|k| {
            get_param_str(params, k)
                .is_some_and(|v| param_targets.iter().any(|e| v.trim().eq_ignore_ascii_case(e)))
        })
    });
    let tag_match = order.tags().is_some_and(|tags| {
        tags.iter()
            .any(|t| tag_targets.iter().any(|e| t.as_str().trim().eq_ignore_ascii_case(e)))
    });
    param_match || tag_match
}

pub(crate) fn has_exit_intent(order: &OrderAny) -> bool {
    order.is_reduce_only() || has_param_or_tag_in(order, &CANONICAL_EXIT_INTENTS, &CANONICAL_EXIT_TAGS)
}

pub(crate) fn is_safe_exit_active(cache: &Cache, norm_sym: &str) -> bool {
    let key = format!("{SAFE_EXIT_CACHE_PREFIX}{norm_sym}");
    cache.get(&key).ok().flatten().is_some_and(|bytes| bytes.as_ref() == b"1")
}

pub(crate) fn format_order_side(side: OrderSide) -> String {
    match side {
        OrderSide::Buy => "BUY".to_string(),
        OrderSide::Sell => "SELL".to_string(),
    }
}

pub(crate) fn active_opposite_linked_entry_leaves_qty(
    order: &OrderAny,
    cache: &Cache,
    exclude_cids: &[ClientOrderId],
) -> Decimal {
    let inst_id = order.instrument_id();
    let side = order.order_side();
    let mut seen: Vec<ClientOrderId> = Vec::new();
    let mut sum = Decimal::ZERO;
    for linked_cid in order.parent_order_id().into_iter().chain(order.linked_order_ids().into_iter().flatten().copied()) {
        if seen.contains(&linked_cid) || exclude_cids.contains(&linked_cid) {
            continue;
        }
        seen.push(linked_cid);
        if let Some(linked) = cache.order(&linked_cid)
            && is_oto_child_of(order, &linked)
            && !has_exit_intent(&linked)
            && same_instrument_or_symbol(&linked.instrument_id(), &inst_id)
            && linked.order_side() != side
            && !linked.is_closed()
        {
            sum += linked.leaves_qty().as_decimal().max(Decimal::ZERO);
        }
    }
    sum
}

pub(crate) fn has_active_opposite_linked_entry(order: &OrderAny, cache: &Cache) -> bool {
    active_opposite_linked_entry_leaves_qty(order, cache, &[]) > Decimal::ZERO
}

pub(crate) fn is_active_exit_order(order: &OrderAny) -> bool {
    !order.is_closed()
}

pub(crate) fn is_active_entry_order(order: &OrderAny) -> bool {
    !order.is_closed() && !matches!(order.status(), OrderStatus::PendingCancel | OrderStatus::Initialized)
}

fn is_active_unlinked_exit_sibling(
    engine: &RustPlanGateEngine,
    order: &OrderAny,
    existing: &OrderAny,
    exclude_cids: &[ClientOrderId],
) -> bool {
    if existing.client_order_id() == order.client_order_id() || exclude_cids.contains(&existing.client_order_id()) {
        return false;
    }
    if existing.status() == OrderStatus::Initialized
        && existing.parent_order_id().is_none()
        && !engine.is_admitted_exit(existing.client_order_id().as_str())
    {
        return false;
    }
    has_exit_intent(existing) && is_active_exit_order(existing) && !is_mutually_oco_or_ouo_linked(order, existing)
}

fn is_valid_opposite_oto_parent(child: &OrderAny, parent: &OrderAny) -> bool {
    is_oto_child_of(child, parent)
        && !has_exit_intent(parent)
        && same_instrument_or_symbol(&parent.instrument_id(), &child.instrument_id())
        && parent.order_side() != child.order_side()
        && !parent.is_closed()
        && parent.leaves_qty().as_decimal() > Decimal::ZERO
}

fn active_opposite_oto_parent(
    child: &OrderAny,
    cache: &Cache,
    extra_orders: &[&OrderAny],
) -> Option<(ClientOrderId, Decimal, Decimal)> {
    let parent_cid = child.parent_order_id()?;
    if let Some(parent) = extra_orders.iter().copied().find(|o| o.client_order_id() == parent_cid) {
        return is_valid_opposite_oto_parent(child, parent)
            .then(|| (parent.client_order_id(), parent.leaves_qty().as_decimal(), parent.filled_qty().as_decimal()));
    }
    let parent = cache.order(&parent_cid)?;
    is_valid_opposite_oto_parent(child, &parent)
        .then(|| (parent.client_order_id(), parent.leaves_qty().as_decimal(), parent.filled_qty().as_decimal()))
}

fn is_targets_own_oto_parent(target: &OrderAny, parent_cid: ClientOrderId) -> bool {
    target.parent_order_id() == Some(parent_cid) || target.linked_order_ids().is_some_and(|ids| ids.contains(&parent_cid))
}

fn is_prefill_order_status(order: &OrderAny) -> bool {
    match order.status() {
        OrderStatus::Initialized | OrderStatus::Submitted => true,
        OrderStatus::PendingUpdate => matches!(order.previous_status(), Some(OrderStatus::Initialized | OrderStatus::Submitted)),
        _ => false,
    }
}

pub(crate) fn is_prefill_oto_child(order: &OrderAny, cache: &Cache, extra_orders: &[&OrderAny]) -> bool {
    is_active_exit_order(order)
        && order.filled_qty().as_decimal() == Decimal::ZERO
        && active_opposite_oto_parent(order, cache, extra_orders)
            .is_some_and(|(_, leaves, filled)| leaves > Decimal::ZERO && filled == Decimal::ZERO)
}

fn effective_oco_ouo_group_exposure(items: &[(&OrderAny, Decimal)]) -> Decimal {
    let mut cliques: Vec<(Vec<&OrderAny>, Decimal)> = Vec::new();
    for &(order, leaves) in items {
        if leaves <= Decimal::ZERO {
            continue;
        }
        if let Some((members, max_leaves)) = cliques
            .iter_mut()
            .find(|(members, _)| members.iter().all(|m| is_mutually_oco_or_ouo_linked(m, order)))
        {
            members.push(order);
            *max_leaves = (*max_leaves).max(leaves);
        } else {
            cliques.push((vec![order], leaves));
        }
    }
    cliques.into_iter().map(|(_, max_leaves)| max_leaves).sum()
}

#[derive(Clone, Copy)]
struct SameParentExposureCtx<'a> {
    cache: &'a Cache,
    scope: &'a BatchSiblingScope<'a>,
    parent_cid: ClientOrderId,
    is_modify: bool,
    order_new_leaves: Decimal,
}

fn is_matching_extra_unlinked_sibling(target: &OrderAny, other: &OrderAny) -> bool {
    other.client_order_id() != target.client_order_id()
        && same_instrument_or_symbol(&other.instrument_id(), &target.instrument_id())
        && other.order_side() == target.order_side()
        && has_exit_intent(other)
        && is_active_exit_order(other)
        && !is_mutually_oco_or_ouo_linked(target, other)
}

type SiblingLeaves<'a> = (&'a OrderAny, Decimal);
type ParentSiblingMap<'a> = AHashMap<ClientOrderId, (Decimal, Vec<SiblingLeaves<'a>>)>;

pub(crate) fn open_unlinked_exit_qty_with_oto_spillover(
    engine: &RustPlanGateEngine,
    target: &OrderAny,
    cache: &Cache,
    scope: &BatchSiblingScope<'_>,
) -> Decimal {
    let inst_id = target.instrument_id();
    let side = target.order_side();
    let cached_refs = cache.orders(None, Some(&inst_id), None, None, Some(side));
    let target_is_prefill_oto = is_prefill_oto_child(target, cache, scope.extra_orders);
    let mut direct_siblings: Vec<(&OrderAny, Decimal)> = Vec::new();
    let mut by_other_parent: ParentSiblingMap<'_> = AHashMap::new();

    let all_siblings = cached_refs
        .iter()
        .filter_map(|existing| {
            let ord: &OrderAny = existing;
            is_active_unlinked_exit_sibling(engine, target, ord, scope.exclude_cids)
                .then(|| (ord, ord.leaves_qty().as_decimal()))
        })
        .chain(
            scope
                .extra_siblings
                .iter()
                .copied()
                .filter(|&(other, _)| is_matching_extra_unlinked_sibling(target, other)),
        );

    for (sibling, leaves) in all_siblings {
        let sibling_prefill = if target.is_reduce_only() {
            sibling.filled_qty().as_decimal() == Decimal::ZERO
        } else {
            is_prefill_order_status(sibling)
        };
        let parent_match = active_opposite_oto_parent(sibling, cache, scope.extra_orders)
            .filter(|&(pid, _, p_filled)| {
                !is_targets_own_oto_parent(target, pid)
                    && ((p_filled == Decimal::ZERO && sibling_prefill)
                        || (target_is_prefill_oto && p_filled > Decimal::ZERO))
            });
        if let Some((parent_cid, parent_leaves, _)) = parent_match {
            by_other_parent
                .entry(parent_cid)
                .or_insert_with(|| (parent_leaves, Vec::new()))
                .1
                .push((sibling, leaves));
        } else {
            direct_siblings.push((sibling, leaves));
        }
    }

    let direct_unlinked = effective_oco_ouo_group_exposure(&direct_siblings);
    let spillover_sum: Decimal = by_other_parent
        .into_values()
        .map(|(p_leaves, kids)| (effective_oco_ouo_group_exposure(&kids) - p_leaves).max(Decimal::ZERO))
        .sum();
    direct_unlinked + spillover_sum
}

pub(crate) fn has_open_unlinked_exit(
    engine: &RustPlanGateEngine,
    order: &OrderAny,
    cache: &Cache,
    exclude_cids: &[ClientOrderId],
) -> bool {
    let inst_id = order.instrument_id();
    let side = order.order_side();
    cache.orders(None, Some(&inst_id), None, None, Some(side)).into_iter().any(|existing| {
        is_active_unlinked_exit_sibling(engine, order, &existing, exclude_cids)
            && existing.leaves_qty().as_decimal() > Decimal::ZERO
    })
}

pub(crate) fn has_post_batch_unlinked_exit(order: &OrderAny, post_batch: &[(&OrderAny, Decimal)]) -> bool {
    let inst_id = order.instrument_id();
    let side = order.order_side();
    post_batch.iter().any(|&(other, leaves)| {
        other.client_order_id() != order.client_order_id()
            && same_instrument_or_symbol(&other.instrument_id(), &inst_id)
            && other.order_side() == side
            && has_exit_intent(other)
            && is_active_exit_order(other)
            && leaves > Decimal::ZERO
            && !is_mutually_oco_or_ouo_linked(order, other)
    })
}

fn capped_sibling_leaves(
    order: &OrderAny,
    ord: &OrderAny,
    ctx: &SameParentExposureCtx<'_>,
    target_filled: Decimal,
    ord_filled: Decimal,
) -> Decimal {
    let leaves = ord.leaves_qty().as_decimal();
    let should_cap = ctx.is_modify
        && is_mutually_oco_or_ouo_linked(order, ord)
        && target_filled == Decimal::ZERO
        && ord_filled == Decimal::ZERO;
    if should_cap { leaves.min(ctx.order_new_leaves) } else { leaves }
}

fn collect_same_parent_cache_exposure<'a>(
    order: &OrderAny,
    cached_refs: &[&'a OrderAny],
    ctx: &SameParentExposureCtx<'_>,
) -> (Decimal, Vec<(&'a OrderAny, Decimal)>) {
    let mut filled_exposure = Decimal::ZERO;
    let mut same_parent_items: Vec<(&'a OrderAny, Decimal)> = Vec::new();
    let target_filled = if ctx.is_modify { order.filled_qty().as_decimal() } else { Decimal::ZERO };
    for &ord in cached_refs {
        let is_eligible = ord.client_order_id() != order.client_order_id()
            && !ctx.scope.exclude_cids.contains(&ord.client_order_id())
            && has_exit_intent(ord)
            && active_opposite_oto_parent(ord, ctx.cache, ctx.scope.extra_orders)
                .is_some_and(|(sib_cid, _, _)| sib_cid == ctx.parent_cid);
        if !is_eligible {
            continue;
        }
        let ord_filled = ord.filled_qty().as_decimal();
        filled_exposure += ord_filled;
        if is_active_exit_order(ord) {
            let capped = capped_sibling_leaves(order, ord, ctx, target_filled, ord_filled);
            same_parent_items.push((ord, capped));
        }
    }
    (filled_exposure, same_parent_items)
}

fn append_extra_same_parent_exposure<'a>(
    order: &OrderAny,
    ctx: &SameParentExposureCtx<'a>,
    filled_exposure: &mut Decimal,
    same_parent_items: &mut Vec<(&'a OrderAny, Decimal)>,
) {
    for &(other, sibling_qty) in ctx.scope.extra_siblings {
        let same_side_exit = other.client_order_id() != order.client_order_id()
            && same_instrument_or_symbol(&other.instrument_id(), &order.instrument_id())
            && other.order_side() == order.order_side()
            && has_exit_intent(other);
        if !same_side_exit {
            continue;
        }
        if active_opposite_oto_parent(other, ctx.cache, ctx.scope.extra_orders)
            .is_some_and(|(sib_cid, _, _)| sib_cid == ctx.parent_cid)
        {
            let other_filled = other.filled_qty().as_decimal();
            *filled_exposure += other_filled;
            if is_active_exit_order(other) {
                same_parent_items.push((other, (sibling_qty - other_filled).max(Decimal::ZERO)));
            }
        }
    }
}

pub(crate) fn check_active_oto_child_cap(
    order: &OrderAny,
    target_qty: Decimal,
    cache: &Cache,
    scope: &BatchSiblingScope<'_>,
    is_modify: bool,
) -> Result<(), String> {
    let Some((parent_cid, parent_leaves, parent_filled)) =
        active_opposite_oto_parent(order, cache, scope.extra_orders)
    else {
        return Ok(());
    };
    let parent_total_qty = parent_filled + parent_leaves;
    let inst_id = order.instrument_id();
    let side = order.order_side();
    let target_filled = if is_modify { order.filled_qty().as_decimal() } else { Decimal::ZERO };
    let order_new_leaves = (target_qty - target_filled).max(Decimal::ZERO);
    let cached_refs = cache.orders(None, Some(&inst_id), None, None, Some(side));
    let cached_ord_refs: Vec<&OrderAny> = cached_refs.iter().map(|r| &**r).collect();
    let ctx = SameParentExposureCtx { cache, scope, parent_cid, is_modify, order_new_leaves };
    let (mut filled_exposure, mut same_parent_items) =
        collect_same_parent_cache_exposure(order, &cached_ord_refs, &ctx);
    filled_exposure += target_filled;
    append_extra_same_parent_exposure(order, &ctx, &mut filled_exposure, &mut same_parent_items);
    same_parent_items.push((order, order_new_leaves));
    let group_exposure = filled_exposure + effective_oco_ouo_group_exposure(&same_parent_items);
    if group_exposure > parent_total_qty {
        let code = if is_modify { "REDUCE_ONLY_MODIFY_EXCEEDS_POSITION" } else { "REDUCE_ONLY_EXIT_EXCEEDS_POSITION" };
        return Err(format!("{code}: OTO exit child exposure ({group_exposure}) > linked_entry_qty ({parent_total_qty})"));
    }
    Ok(())
}

fn is_valid_opposite_batch_entry(order: &OrderAny, other: &OrderAny) -> bool {
    other.client_order_id() != order.client_order_id()
        && same_instrument_or_symbol(&other.instrument_id(), &order.instrument_id())
        && other.order_side() != order.order_side()
        && !has_exit_intent(other)
        && other.quantity().as_decimal() > Decimal::ZERO
}

fn is_reduce_only_capacity_partner(order: &OrderAny, other: &OrderAny, orders: &[OrderAny]) -> bool {
    if !is_valid_opposite_batch_entry(order, other) {
        return false;
    }
    let direct_unlinked = order.parent_order_id().is_none() && other.contingency_type() != Some(ContingencyType::Oto);
    let sibling_oco_oto = order.parent_order_id().is_none_or(|p| p == other.client_order_id())
        && orders.iter().any(|c| is_oto_child_of(c, other) && is_mutually_oco_or_ouo_linked(order, c));
    is_oto_child_of(order, other) || direct_unlinked || sibling_oco_oto
}

fn batch_linked_entry_qty(order: &OrderAny, orders: &[OrderAny]) -> Decimal {
    orders
        .iter()
        .filter(|other| is_valid_opposite_batch_entry(order, other) && is_oto_child_of(order, other))
        .map(|other| other.quantity().as_decimal())
        .sum()
}

fn batch_entry_capacity_for_reduce_only(order: &OrderAny, orders: &[OrderAny]) -> Decimal {
    orders
        .iter()
        .filter(|other| is_reduce_only_capacity_partner(order, other, orders))
        .map(|other| other.quantity().as_decimal())
        .sum()
}

fn check_verified_exit_with_capacity(
    engine: &RustPlanGateEngine,
    order: &OrderAny,
    cache: &Cache,
    scope: &BatchSiblingScope<'_>,
    total_opp: Decimal,
) -> Result<bool, String> {
    let order_qty = order.quantity().as_decimal();
    let unlinked = open_unlinked_exit_qty_with_oto_spillover(engine, order, cache, scope);
    if order.is_reduce_only() {
        if unlinked + order_qty > total_opp {
            return Err(format!(
                "REDUCE_ONLY_EXIT_EXCEEDS_POSITION: existing_unlinked_exit_leaves ({unlinked}) + order_qty ({order_qty}) > total_opp_capacity ({total_opp})"
            ));
        }
        return Ok(true);
    }
    Ok(unlinked + order_qty <= total_opp)
}

fn is_candidate_exit_leg(order: &OrderAny, plan_item: Option<&RustPlanItemEnvelope>) -> Result<bool, String> {
    let order_qty = order.quantity().as_decimal();
    if order.is_reduce_only() {
        if order_qty <= Decimal::ZERO {
            return Err(format!("INVALID_QUANTITY: reduce-only exit quantity must be > 0, got {order_qty}"));
        }
        return Ok(true);
    }
    Ok(has_exit_intent(order) && is_opposite_to_plan_side(plan_item, order.order_side()) && order_qty > Decimal::ZERO)
}

pub(crate) fn is_verified_exit_for_submit(
    engine: &RustPlanGateEngine,
    order: &OrderAny,
    cache: &Cache,
    plan_item: Option<&RustPlanItemEnvelope>,
) -> Result<bool, String> {
    if !is_candidate_exit_leg(order, plan_item)? {
        return Ok(false);
    }
    let scope = BatchSiblingScope::default();
    let order_qty = order.quantity().as_decimal();
    check_active_oto_child_cap(order, order_qty, cache, &scope, false)?;
    let account_id = resolve_order_account_id(cache, order);
    let total_opp = open_opposite_pos_qty(cache, &order.instrument_id(), order.order_side(), account_id.as_ref())
        + active_opposite_linked_entry_leaves_qty(order, cache, &[]);
    if !order.is_reduce_only() && (total_opp <= Decimal::ZERO || order_qty > total_opp) {
        return Ok(false);
    }
    check_verified_exit_with_capacity(engine, order, cache, &scope, total_opp)
}

pub(crate) fn is_verified_exit_for_batch(
    engine: &RustPlanGateEngine,
    order: &OrderAny,
    batch: &BatchOrderSet<'_>,
    cache: &Cache,
    plan_item: Option<&RustPlanItemEnvelope>,
) -> Result<bool, String> {
    if !is_candidate_exit_leg(order, plan_item)? {
        return Ok(false);
    }
    let inst_id = order.instrument_id();
    let side = order.order_side();
    let extra_orders: Vec<&OrderAny> = batch.orders.iter().collect();
    let extra_siblings: Vec<(&OrderAny, Decimal)> = batch.orders.iter().map(|o| (o, o.quantity().as_decimal())).collect();
    let scope = BatchSiblingScope { exclude_cids: batch.batch_cids, extra_orders: &extra_orders, extra_siblings: &extra_siblings };
    let order_qty = order.quantity().as_decimal();
    check_active_oto_child_cap(order, order_qty, cache, &scope, false)?;
    let batch_cap = if order.is_reduce_only() {
        batch_entry_capacity_for_reduce_only(order, batch.orders)
    } else {
        batch_linked_entry_qty(order, batch.orders)
    };
    let account_id = resolve_order_account_id(cache, order);
    let total_opp = open_opposite_pos_qty(cache, &inst_id, side, account_id.as_ref())
        + batch_cap
        + active_opposite_linked_entry_leaves_qty(order, cache, batch.batch_cids);
    if !order.is_reduce_only() && (total_opp <= Decimal::ZERO || order_qty > total_opp) {
        return Ok(false);
    }
    check_verified_exit_with_capacity(engine, order, cache, &scope, total_opp)
}

pub(crate) fn is_verified_exit_for_modify(
    order: &OrderAny,
    cache: &Cache,
    plan_item: Option<&RustPlanItemEnvelope>,
) -> bool {
    if order.is_reduce_only() {
        return true;
    }
    if !has_exit_intent(order) || !is_opposite_to_plan_side(plan_item, order.order_side()) {
        return false;
    }
    let account_id = resolve_order_account_id(cache, order);
    open_opposite_pos_qty(cache, &order.instrument_id(), order.order_side(), account_id.as_ref()) > Decimal::ZERO
        || has_active_opposite_linked_entry(order, cache)
}
