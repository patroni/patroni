.. _ha_multi_dc:

==========================
HA Across Failure Domains
==========================

.. _ha_multi_dc_introduction:

Introduction
------------

.. _ha_multi_dc_failure_domain:

What is a failure domain?
^^^^^^^^^^^^^^^^^^^^^^^^^

    A failure domain encompasses a physical or logical section of the computing environment that is negatively affected when a critical device or service experiences problems. To put it another way, failure domains are regions or components of infrastructure that could fail.

    -- `Wikipedia <https://en.wikipedia.org/wiki/Failure_domain>`__

A failure domain can be a physical location (such as a data center, an availability zone, or a region) or any other grouping that matters operationally. This document refers to failure domains as *sites*.

.. _ha_multi_dc_options:

Deployment options
^^^^^^^^^^^^^^^^^^

Patroni supports the following ways to run PostgreSQL across multiple sites:

- A single Patroni cluster that spans all sites and uses one shared DCS. Patroni can fail over to any site automatically, and replication between the sites can be synchronous or asynchronous (see :ref:`replication modes <replication_modes>`).
- The same single cluster in :ref:`site-aware mode <site_awareness>`. Every member knows its site, which Patroni takes into account for failover, switchover, replica creation, and synchronous standby selection.
- :ref:`Independent clusters <independent_standby_clusters>`, each with its own DCS, where the clusters in the other sites run as :ref:`standby clusters <standby_cluster>`. Moving the leader to another site is a manual operation.

The first two options rely on a DCS cluster that spans the sites (see :ref:`ha_multi_dc_dcs_considerations`).

.. _ha_multi_dc_dcs_considerations:

DCS considerations
^^^^^^^^^^^^^^^^^^

A single Patroni cluster that spans multiple sites is only as resilient as the DCS cluster supporting it. Postgres can run as the primary only while Patroni can update the leader key, so the DCS has to maintain quorum to stay operational. In a typical three-node DCS cluster, the quorum is two, meaning that at least two nodes have to be connected to each other. If any two nodes share a potential point of failure (for example, they are attached to the same network component), a failure there brings the whole Patroni cluster into read-only mode, unless :ref:`DCS failsafe mode <dcs_failsafe_mode>` is enabled and the primary can still reach all other members.

Consider an example with two data centers, where two of the three DCS nodes are in data center A. If data center A goes offline entirely (because of a power outage, a fire, or a severed network connection), the remaining DCS node in data center B cannot form a quorum on its own, and the whole DCS cluster becomes inoperable. Patroni then cannot elect a new leader if the former leader was in data center A, and has to demote the leader if it was in data center B. This avoids a split-brain and keeps the data safe.

To survive a full site outage, the DCS therefore has to span at least three sites. If running Postgres in two sites is sufficient, the third site only needs to host a single DCS node. If your infrastructure has only two sites, hosting this third node (called a *quorum node*) on public cloud infrastructure is a viable option.

The following diagram shows a deployment that spans three sites, with one DCS node and one Postgres node in each of them:

.. image:: _static/multi-dc-synchronous-replication.png

.. _ha_multi_dc_cross_site_latency:

Cross-site latency
~~~~~~~~~~~~~~~~~~

If the network latency between sites is high, the DCS might require special tuning. For example, etcd uses a heartbeat interval of 100 ms and an election timeout of 1 s by default. If the round-trip time between sites exceeds 100 ms, these values should be increased (see the `etcd tuning guide <https://etcd.io/docs/latest/tuning/>`__).

.. _site_awareness:

Site-aware mode
---------------

Site-aware mode makes Patroni clusters that span multiple sites more resilient to temporary outages. Its main feature is *site awareness*: each member belongs to exactly one site and publishes it in DCS, so all members know the topology of the cluster. Sites are not hierarchical.

Site awareness influences several decisions Patroni makes:

- which member becomes the :ref:`clone source <site_awareness_bootstrap>` for a new replica during bootstrap or reinit;
- whether :ref:`automatic failover <site_awareness_failover>` promotes a member in the site of the former leader or in another site;
- which site a :ref:`manual switchover <site_awareness_switchover>` moves the leader to;
- which replicas are eligible to :ref:`become synchronous standbys <site_awareness_synchronous>`.

During an automatic failover, members in the site of the failed leader are preferred over equally healthy members in other sites. This makes automatic cross-site failover possible while keeping site changes to a minimum.

The site that hosts the Patroni leader is called the *leader site*, and the other sites are *standby sites*. A failover (or switchover) that moves the leader to another site is called a *cross-site* failover (or switchover). Members in the site under discussion are *site-local*; members in other sites are *remote*.

.. _site_awareness_when_to_use:

When to use site-aware mode
^^^^^^^^^^^^^^^^^^^^^^^^^^^

Site-aware mode is useful when automatic cross-site failover is needed, but keeping the writable Postgres instance in its current site is preferred. Such cases include, among others:

- sites with unequal network speed or bandwidth;
- setups where switching sites causes interruptions.

Site-aware mode is most likely not useful if:

- the network between the sites is reliable, has sufficient bandwidth, and has low latency (below 10 ms); or
- moving the writable Postgres instance to another site doesn't cause problems for the application.

In these cases, a regular Patroni cluster that spans the sites without the ``site`` attribute is a simpler and more robust solution. If the sites cannot share a single DCS cluster, consider :ref:`independent standby clusters <independent_standby_clusters>` instead.

.. _site_awareness_configuration:

Configuring the ``site`` attribute
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Site-aware mode is enabled by assigning a site to the members. The site is a non-empty string set either as the ``site`` key in the local :ref:`YAML configuration <global_settings>` or as the ``PATRONI_SITE`` :ref:`environment variable <environment>`. All members with the same value form a site:

.. code:: YAML

    name: postgresql0
    namespace: default
    site: dc1

.. warning::

    Configure ``site`` either on all members or on none of them. In a mixed setup, where only some members have a site, the overall behaviour is hard to predict:

    - Members without a site are never site-local to other members. They take part in an automatic failover like members of a standby site, are not preferred as clone sources, never match a switchover to a site, and are never picked as synchronous standbys in the ``local_only``, ``remote_only``, ``prefer_local``, and ``prefer_remote`` modes.
    - Members without a site pick their clone source without any site preference.
    - If the leader has no site, ``synchronous_cross_site`` has no effect, and the leader site recorded in DCS is cleared, so automatic failover ignores sites.

.. _site_awareness_failover:

Automatic failover
^^^^^^^^^^^^^^^^^^

If an automatic failover is necessary, one of the healthiest members becomes the new leader. Site awareness doesn't change which members are considered healthy: the standard checks (WAL position, ``nofailover`` tag, ``maximum_lag_on_failover``, watchdog functionality, and so on; see :ref:`failover_healthcheck`) are applied first. Among the remaining members with the most advanced WAL position, Patroni then takes the leader site into account (the ``current_site`` field of the ``/status`` key):

- If such a member exists in the leader site, members in other sites decline to take part in the leader race, and the failover stays in the leader site.
- Otherwise, Patroni logs that it is performing a cross-site failover and proceeds with the remaining eligible members.

.. note::

    The ``failover_priority`` tag is compared only among the members that remain after the site filter. A replica with a higher ``failover_priority`` is preferred when several members of the same site are equally eligible.

.. note::

    With ``synchronous_mode: on``, only synchronous standbys can take part in an automatic failover, so ``synchronous_cross_site`` also determines where an automatic failover can land. For example, with ``remote_only`` an automatic failover always moves the leader to another site, and with ``local_only`` it keeps the leader in its site. See :ref:`site_awareness_synchronous`.

.. warning::

    Site preference never overrides the WAL position: if a member in another site has received more WAL than all eligible members of the leader site, it is promoted to minimize data loss.

.. _site_awareness_bootstrap:

Bootstrap and reinit
^^^^^^^^^^^^^^^^^^^^

When a replica has to be created from scratch, either because a member without a data directory joins the cluster or because ``patronictl reinit`` is invoked, Patroni picks the member to clone from. That member is used as the source for ``pg_basebackup`` or a :ref:`custom replica creation method <custom_replica_creation>`. The selection prefers members in the same site as the new replica:

1. Among running members with the ``clonefrom`` tag, Patroni first considers site-local members. If at least one of them is available, the choice is restricted to them.
2. If no site-local ``clonefrom`` member is available but the leader is in the same site, Patroni clones from the leader instead of a remote replica.
3. Only if neither of the above yields a candidate does Patroni widen the search to the whole cluster: any running ``clonefrom`` member or, finally, the leader.

See :ref:`replica_imaging_and_bootstrap` for the surrounding bootstrap workflow.

.. _site_awareness_switchover:

Manual switchover to a site
^^^^^^^^^^^^^^^^^^^^^^^^^^^

:ref:`patronictl switchover <patronictl_switchover>` and the :ref:`POST /switchover <switchover_api>` REST API endpoint accept an optional site (``--site`` and the ``site`` field, respectively): instead of naming a candidate, you can request a switchover to any healthy member of the given site. For example, to move the leader ``postgresql0`` from ``dc1`` to ``dc2``:

.. code:: bash

    $ patronictl -c postgres0.yml switchover --leader postgresql0 --site dc2

    # REST API equivalent
    $ curl -s http://localhost:8008/switchover -XPOST -d \
        '{"leader":"postgresql0","site":"dc2"}'

The leader steps down only if at least one healthy member is available in the requested site. During the subsequent leader race, members outside the requested site decline to race as long as an equally up-to-date member of the requested site is available (see :ref:`site_awareness_failover`).

Note that:

- ``patronictl switchover`` rejects ``--candidate`` together with ``--site`` as mutually exclusive.
- The ``POST /switchover`` endpoint ignores ``site`` if ``candidate`` is present in the request body.
- With ``synchronous_mode`` enabled, a switchover can promote only synchronous standbys, so the requested site must host at least one of them.
- A failover (``patronictl failover`` or ``POST /failover``) always requires an explicit candidate. ``patronictl failover --site`` only narrows down the list of candidates shown at the interactive prompt.

.. _site_awareness_synchronous:

Cross-site synchronous mode
^^^^^^^^^^^^^^^^^^^^^^^^^^^

When a Patroni cluster spans multiple sites, the choice of synchronous standbys has a direct impact on the latency, durability, and failure domain of committed writes. The ``synchronous_cross_site`` :ref:`dynamic configuration <dynamic_configuration>` option lets you constrain this choice based on the ``site`` attribute of each member.

The option is only meaningful when ``synchronous_mode`` is enabled (set to ``on`` or ``quorum``). If the primary has no ``site`` configured, the cross-site logic is bypassed entirely, and the selection falls back to the plain ``any`` ordering regardless of the configured mode. Replicas without a configured site are never selected in the ``local_only``, ``remote_only``, ``prefer_local``, and ``prefer_remote`` modes, while the ``balanced`` mode adds them at the end of its round-robin order.

Available modes
~~~~~~~~~~~~~~~

- ``any`` (default): no site-based filtering is applied, and eligible replicas from any site may be picked. This is the historical behaviour and is recommended only when the network topology of the cluster is sufficiently homogeneous that no site is privileged over the others.

- ``local_only``: only replicas in the same site as the primary are considered. This minimises commit latency, because synchronous acknowledgements stay within the leader site. If no local replica is available, ``synchronous_standby_names`` is set to an empty value, and the primary temporarily falls back to asynchronous replication. With ``synchronous_mode_strict``, writes are blocked instead until a local replica becomes available again. If any of the last known synchronous standbys from the ``/sync`` key is a cluster member that doesn't satisfy the mode (for example, after a cross-site failover), Patroni removes it from the ``/sync`` key and from ``synchronous_standby_names``, so that the remaining ones can still be promoted. If the ``/sync`` key has a ``quorum`` greater than 0, as can be the case with ``synchronous_mode: quorum``, Patroni removes all of them, because a commit might exist only on the removed standby. If no standby remains, ``synchronous_standby_names`` is set to the ``__patroni_strict_sync_replica_placeholder__`` placeholder. Standbys that are no longer cluster members don't trigger the removal, because their site is unknown.

- ``remote_only``: only replicas in sites other than the primary's site are considered. This ensures that each commit is durably acknowledged by a replica in a different failure domain, at the cost of higher commit latency. The behaviour when no remote replica is available mirrors ``local_only``.

- ``prefer_local``: local replicas are preferred, but if there are not enough healthy local replicas without the ``nofailover`` tag to satisfy ``synchronous_node_count``, the remaining slots are filled with the highest-priority remote replicas. As in the ``any`` mode, replicas with the ``nofailover`` tag are picked last, so a remote replica can take the place of a local replica with the tag. This is useful when you want to minimise latency under normal conditions, but still keep up to ``synchronous_node_count`` synchronous standbys when local replicas fail.

- ``prefer_remote``: the mirror of ``prefer_local``. Remote replicas are preferred, but local replicas are used to fill any shortage of remote replicas without the ``nofailover`` tag. This is the right choice when durability is prioritised over latency, but you still want to fall back to local replicas during an outage of the remote sites.

- ``balanced``: replicas are picked round-robin across sites. Patroni groups the eligible replicas by site, keeping their priority order within each site, and orders the remote sites by the priority of their top replica. For example, at equal ``sync_priority``, the site of a current synchronous standby comes before a site that only has asynchronous replicas. It then interleaves the groups: the first replica of each remote site, then the first local replica, then the second replica of each remote site, and so on. Replicas without a configured site are added at the end of the list. Finally, replicas with the ``nofailover`` tag are moved behind all replicas without it. ``balanced`` is intended for clusters that span three or more sites and want to spread the synchronous standbys across as many sites as possible.

.. note::

    ``balanced`` doesn't work well with ``synchronous_mode: quorum``. In quorum mode, Patroni lists all eligible replicas in ``synchronous_standby_names`` rather than only the first ``synchronous_node_count`` ones, and PostgreSQL's ``ANY`` semantics don't take the order of the standbys into account when deciding which acknowledgements satisfy a commit. Consequently, ``balanced`` doesn't guarantee that commit acknowledgements come from different sites; they may all come from a single site if it has enough eligible replicas.

Interaction with ``synchronous_node_count`` and ``sync_priority``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

On every HA loop iteration, the primary selects the synchronous standbys in the following steps:

1. **Build the eligible set.** Patroni reads ``pg_stat_replication`` on the primary, joins each row with the corresponding member from DCS, and excludes cascading replicas, ``nosync`` members, and the primary itself.
2. **Sort by sync_priority.** The eligible set is sorted in descending order by ``sync_priority`` (higher is preferred), then by ``sync_state`` (``sync`` before ``async``), then by the relevant LSN column (``write``, ``flush``, or ``replay``, depending on the ``synchronous_commit`` setting).
3. **Stable sort by nofailover.** A second stable sort puts replicas without the ``nofailover`` tag *before* replicas with it, without disturbing the priority order from step 2.
4. **Apply maximum_lag_on_syncnode.** Replicas whose LSN lag exceeds the configured threshold are skipped.
5. **Apply synchronous_cross_site.** The remaining replicas are partitioned by site and reordered according to the configured mode. The mode decides **which sites contribute replicas and in which order**; the order from steps 2–3 is preserved *within each site*. With ``prefer_local`` and ``prefer_remote``, the replicas of the other sites are kept as a reserve.
6. **Pick the synchronous standbys.** With ``prefer_local`` and ``prefer_remote``, if the preferred sites have fewer than ``synchronous_node_count`` replicas without the ``nofailover`` tag, the top replicas from the reserve are appended to make up the difference. The resulting list is stable-sorted again, so that replicas without the ``nofailover`` tag come first. With ``synchronous_mode: on``, Patroni picks the first ``synchronous_node_count`` replicas from this list. With ``synchronous_mode: quorum``, it picks all replicas without the ``nofailover`` tag from this list, and adds replicas with the tag only while fewer than ``synchronous_node_count`` replicas are picked.

.. _site_awareness_limitations:

Limitations and caveats
^^^^^^^^^^^^^^^^^^^^^^^

- A member belongs to exactly **one** site at a time. Hierarchies (for example, region and availability zone) must be encoded as a single string.
- ``site`` is a *hint*, not a hard isolation boundary. The ``site`` attribute is read from the local configuration and propagated through DCS; a misconfigured member with the wrong ``site`` value influences failover and synchronous standby selection as if it really were in that site.
- ``local_only`` and ``remote_only`` combined with ``synchronous_mode_strict`` are the only site-aware modes that **block writes** when the selected sites have no eligible replica, even if replicas are available in other sites.
- Without ``synchronous_mode_strict``, ``local_only`` and ``remote_only`` fall back to asynchronous replication when the selected sites have no eligible replica. With ``synchronous_mode: on``, as in regular :ref:`synchronous mode <synchronous_mode>`, no standby is promoted automatically if the primary fails during that time.
- Members of other sites stay out of the leader race as long as a member of the preferred site (the leader site, or the site requested for a switchover) looks eligible through its REST API. If that member can't actually take the leader lock, for example because it can't reach the DCS, its ``pre_promote`` script keeps failing, or its timeline is still catching up, the cluster stays without a leader until that member succeeds or stops looking eligible. The same applies to members with a lower ``failover_priority`` while a member with a higher one looks eligible.
- Site awareness needs all members to run a Patroni version that supports it. During a rolling upgrade, older leaders ignore ``site`` in a switchover request and switch over to any member, and older members don't publish their site, so they are treated as members without a site.

.. _independent_standby_clusters:

Independent standby cluster
----------------------------

A single Patroni cluster with a shared DCS, with or without site-aware mode, is the preferred design when the sites can participate in one failure-management domain. When the sites must use independent DCS clusters, or when the network between them cannot safely support a single multi-site cluster, use a Patroni :ref:`standby cluster <standby_cluster>` as an alternative. With only two data centers, for example, the standby cluster can run in the second data center and be manually promoted if the first site is down.

The following diagram shows this architecture:

.. image:: _static/multi-dc-asynchronous-replication.png

Automatic promotion is not possible because an independent DCS in DC2 cannot determine the state of the cluster in DC1, so changing the roles of the clusters is always a manual operation.

.. _independent_standby_clusters_switch:

Planned switch to another data center
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

To move the primary from DC1 to DC2 without losing transactions, DC2 must have received all WAL written in DC1 before it is promoted. :ref:`patronictl demote-cluster <patronictl_demote_cluster>` only waits until the DC1 cluster runs as a standby cluster. It doesn't check whether DC2 has caught up, which might not be the case if DC2 replicates through a cascading replica or with ``restore_command``, or wasn't connected when DC1 was demoted. Use the following steps:

1. Stop the applications writing to DC1, so that nothing commits after the recorded position, and record the last flushed WAL position of the DC1 primary:

   .. code:: bash

       $ patronictl -c postgres0.yml query batman -U postgres -c "SELECT pg_current_wal_flush_lsn()"
       pg_current_wal_flush_lsn
       0/5000060

2. Convert the DC1 cluster into a standby cluster:

   .. code:: bash

       $ patronictl -c postgres0.yml demote-cluster batman \
           --host 192.0.2.20 --port 5432 --primary-slot-name batman

3. Wait until the standby leader of DC2 has replayed WAL up to the recorded position, that is, until this query returns ``True``:

   .. code:: bash

       $ patronictl -c postgres1.yml query batman -U postgres -c "SELECT pg_last_wal_replay_lsn() >= '0/5000060'"
       ?column?
       True

4. Promote the DC2 cluster with :ref:`patronictl promote-cluster <patronictl_promote_cluster>`:

   .. code:: bash

       $ patronictl -c postgres1.yml promote-cluster batman

If DC2 doesn't reach the recorded position, don't promote it. Fix the replication first, or make DC1 writable again with ``patronictl promote-cluster``.

.. warning::
    Do not promote the target cluster before demoting the source cluster. Both clusters can otherwise be writable, creating a split-brain.

.. _independent_standby_clusters_failure:

Data center failure
^^^^^^^^^^^^^^^^^^^

If DC1 is down or unreachable, it cannot be demoted. DC2 cannot distinguish a failed DC1 from a network partition, so before promoting the DC2 cluster, make sure that the DC1 cluster cannot accept writes, for example by fencing it with STONITH. Otherwise, both clusters can be writable, creating a split-brain.

When DC1 comes back, don't start it as a regular cluster, because it would come up as a writable primary. ``patronictl demote-cluster`` requires a running leader, so instead add the ``standby_cluster`` section to the dynamic configuration of the DC1 cluster with :ref:`patronictl edit-config <patronictl_edit_config>` before starting it. Patroni then runs ``pg_rewind`` automatically if the DC1 cluster has diverged from the new primary, which requires ``use_pg_rewind`` and either data checksums or ``wal_log_hints``; otherwise, the DC1 cluster has to be rebuilt. Either way, transactions that were committed in DC1 but never replicated to DC2 are lost.
