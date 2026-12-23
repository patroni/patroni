.. _dynamic_configuration:

==============================
Dynamic Configuration Settings
==============================

Dynamic configuration is stored in the DCS (Distributed Configuration Store) and applied on all cluster nodes.

In order to change the dynamic configuration you can use either :ref:`patronictl_edit_config` tool or Patroni :ref:`REST API <rest_api>`.

-  **loop\_wait**: the number of seconds the loop will sleep. Default value: 10, minimum possible value: 1
-  **ttl**: the TTL to acquire the leader lock (in seconds). Think of it as the length of time before initiation of the automatic failover process. Default value: 30, minimum possible value: 20
-  **retry\_timeout**: timeout for DCS and PostgreSQL operation retries (in seconds). DCS or network issues shorter than this will not cause Patroni to demote the leader. Default value: 10, minimum possible value: 3

.. warning::
    when changing values of **loop_wait**, **retry_timeout**, or **ttl** you have to follow the rule:

    .. code-block:: python

        loop_wait + 2 * retry_timeout <= ttl

.. note::
    Patroni also uses these values to configure TCP keepalives for ``libpq`` connections to other members of the
    cluster, opened by Patroni itself and by ``pg_rewind``, ``pg_basebackup``, or a custom replica creation method
    that uses the provided ``connstring``. Keepalive probes start after ``loop_wait + retry_timeout`` seconds of
    inactivity and the connection is considered dead if the peer doesn't respond within ``ttl`` seconds, the same as
    for connections to Etcd v3 and Kubernetes API. That is, ``keepalives_idle``, ``keepalives_interval``,
    ``keepalives_count``, and for PostgreSQL 12+ ``tcp_user_timeout`` connection parameters are set. These
    parameters are not added to ``primary_conninfo``: the WAL receiver relies on ``wal_receiver_timeout``.


-  **primary\_race\_backoff**: postpones leader race on standbys by ``primary_race_backoff`` seconds if WAL replication from the primary is still advancing. It allows to minimize unnecessary failovers caused by briefly unresponsive Patroni. Default value: 0 (disabled).
-  **maximum\_lag\_on\_failover**: the maximum bytes a follower may lag to be able to participate in leader election.
-  **maximum\_lag\_on\_syncnode**: the maximum bytes a synchronous follower may lag before it is considered as an unhealthy candidate and swapped by healthy asynchronous follower. Patroni utilize the max replica lsn if there is more than one follower, otherwise it will use leader's current wal lsn. Default is -1, Patroni will not take action to swap synchronous unhealthy follower when the value is set to 0 or below. Please set the value high enough so Patroni won't swap synchrounous follower frequently during high transaction volume.
-  **max\_timelines\_history**: maximum number of timeline history items kept in DCS.  Default value: 0. When set to 0, it keeps the full history in DCS.
-  **primary\_start\_timeout**: the amount of time a primary is allowed to recover from failures before failover is triggered (in seconds). Default is 300 seconds. When set to 0 failover is done immediately after a crash is detected if possible. When using asynchronous replication a failover can cause lost transactions. Worst case failover time for primary failure is: loop\_wait + primary\_start\_timeout + loop\_wait, unless primary\_start\_timeout is zero, in which case it's just loop\_wait. Set the value according to your durability/availability tradeoff.
-  **primary\_stop\_timeout**: The number of seconds Patroni is allowed to wait when stopping Postgres and effective only when synchronous_mode is enabled. When set to > 0 and the synchronous_mode is enabled, Patroni sends SIGKILL to the postmaster if the stop operation is running for more than the value set by primary\_stop\_timeout. Set the value according to your durability/availability tradeoff. If the parameter is not set or set <= 0, primary\_stop\_timeout does not apply.
-  **terminate\_logical\_walsenders\_on\_switchover**: when ``true``, a planned switchover from this node sends SIGTERM to its logical walsenders, so that a slow or stalled consumer doesn't delay the switchover. Defaults to ``false``. Failover, restarts, and shutdown are unaffected. Requires PostgreSQL 11+ and a POSIX system. The termination happens after fast shutdown has started and user backends have closed, following a one second grace period (and a second SIGTERM one second later if a sender is stuck). Without a running watchdog this adds a wait for user backends of up to ``primary_stop_timeout``. Patroni never drops slots, never sends SIGKILL, and does not touch physical walsenders. The feature is only applied when every member without the ``nofailover`` tag is reachable, streams on the primary's timeline, and holds a valid copy of the affected slots: either a synced PostgreSQL 17+ failover slot, or a Patroni-copied permanent slot that the replica reports in ``logical_slots_ready`` of ``GET /patroni``. Otherwise the normal shutdown is used. As with a failover, a replica's slot that PostgreSQL invalidates before the promotion (for example because of ``max_slot_wal_keep_size`` or ``idle_replication_slot_timeout``) is not guarded against. Consumers must tolerate disconnects and duplicate changes and resume from their own durable offsets, because a replica's slot can lag. The cluster state is taken from the HA loop without extra DCS reads, so concurrent changes not yet observed are not detected; leave the option disabled if they can't be excluded.
-  **synchronous\_mode**: turns on synchronous replication mode. Possible values: ``off``, ``on``, ``quorum``. In this mode the leader takes care of management of ``synchronous_standby_names``, and only the last known leader, or one of synchronous replicas, are allowed to participate in leader race. Synchronous mode makes sure that successfully committed transactions will not be lost at failover, at the cost of losing availability for writes when Patroni cannot ensure transaction durability. See :ref:`replication modes documentation <replication_modes>` for details.
-  **synchronous\_mode\_strict**: prevents disabling synchronous replication if no synchronous replicas are available, blocking all client writes to the primary. When this option is set and no eligible replica is streaming, Patroni keeps ``synchronous_standby_names`` pointing to the last known synchronous nodes from the ``/sync`` DCS key, or uses the internal placeholder ``__patroni_strict_sync_replica_placeholder__`` when no prior sync state exists. The node ``name`` in ``patroni.yaml`` must not be set to ``__patroni_strict_sync_replica_placeholder__``. See :ref:`replication modes documentation <replication_modes>` for details.
-  **synchronous\_node\_count**: if ``synchronous_mode`` is enabled, this parameter is used by Patroni to manage the precise number of synchronous standby instances and adjusts the state in DCS and the ``synchronous_standby_names`` parameter in PostgreSQL as members join and leave. If the parameter is set to a value higher than the number of eligible nodes, it will be automatically adjusted. Defaults to ``1``.
-  **synchronous\_cross\_site**: controls how Patroni selects synchronous standbys when the cluster spans multiple sites. Only takes effect when ``synchronous_mode`` is enabled and the primary has the ``site`` attribute configured. Possible values:

   -  ``any`` (default): no site-based filtering; any eligible replica may be selected as synchronous.
   -  ``local_only``: only replicas located in the same site as the primary are eligible. If no local replicas are available, Patroni falls back to asynchronous replication, or blocks writes if ``synchronous_mode_strict`` is enabled.
   -  ``remote_only``: only replicas located in sites other than the primary's site are eligible. If no remote replicas are available, Patroni falls back to asynchronous replication, or blocks writes if ``synchronous_mode_strict`` is enabled.
   -  ``prefer_local``: local replicas are preferred, but the selection is padded with remote replicas if there are not enough local replicas without the ``nofailover`` tag to satisfy ``synchronous_node_count``.
   -  ``prefer_remote``: remote replicas are preferred, but the selection is padded with local replicas if there are not enough remote replicas without the ``nofailover`` tag to satisfy ``synchronous_node_count``.
   -  ``balanced``: replicas are picked round-robin across sites, picking one replica from each remote site, then one from the local site, repeating until ``synchronous_node_count`` replicas are selected. Remote sites are ordered by the priority of their top replica. Replicas without a configured site are considered after the replicas with a site, and replicas with the ``nofailover`` tag after all replicas without it.

   Replicas without a configured site are selected only in the ``any`` and ``balanced`` modes. When ``synchronous_cross_site`` is set to ``local_only`` or ``remote_only``, ``synchronous_mode_strict`` is enabled, and no matching replica is available, all writes are blocked until a qualifying replica becomes available again. If any of the last known synchronous standbys from the ``/sync`` key is a cluster member that doesn't satisfy the mode (for example, after a cross-site failover), Patroni removes it from the ``/sync`` key and from ``synchronous_standby_names``. If the ``/sync`` key has a ``quorum`` greater than 0, as can be the case with ``synchronous_mode: quorum``, Patroni removes all of them, because a commit might exist only on the removed standby. If no standby remains, Patroni writes the ``__patroni_strict_sync_replica_placeholder__`` sentinel into ``synchronous_standby_names``. See :ref:`cross-site synchronous mode <site_awareness_synchronous>` documentation for details.
-  **failsafe\_mode**: Enables :ref:`DCS Failsafe Mode <dcs_failsafe_mode>`. Defaults to `false`.
-  **postgresql**:

   -  **use\_pg\_rewind**: whether or not to use pg_rewind. Defaults to `false`. Note that either the cluster must be initialized with ``data page checksums`` (``--data-checksums`` option for ``initdb``) and/or ``wal_log_hints`` must be set to ``on``, or ``pg_rewind`` will not work.
   -  **use\_slots**: whether or not to use replication slots. Defaults to `true` on PostgreSQL 9.4+.
   -  **recovery\_conf**: additional configuration settings written to recovery.conf when configuring follower. There is no recovery.conf anymore in PostgreSQL 12, but you may continue using this section, because Patroni handles it transparently.
   -  **parameters**: configuration parameters (GUCs) for Postgres in format ``{max_connections: 100, wal_level: "replica", max_wal_senders: 10, wal_log_hints: "on"}``. Many of these are required for replication to work.
   -  **parameters_primary**: (optional) role-specific parameter overrides for primary. These values are merged with and override the base **parameters**.
   -  **parameters_replica**: (optional) role-specific parameter overrides for replica. These values are merged with and override the base **parameters**.
   -  **parameters_standby_leader**: (optional) role-specific parameter overrides for standby_leader. These values are merged with and override the base **parameters**.

   -  **pg\_hba**: list of lines that Patroni will use to generate ``pg_hba.conf``. Patroni ignores this parameter if ``hba_file`` PostgreSQL parameter is set to a non-default value.

      -  **- host all all 0.0.0.0/0 md5**
      -  **- host replication replicator 127.0.0.1/32 md5**: A line like this is required for replication.

   -  **pg\_hba\_primary**: (optional) role-specific pg_hba entries for primary. These completely replace **pg_hba** (no merging). If not defined, **pg_hba** is used.
   -  **pg\_hba\_replica**: (optional) role-specific pg_hba entries for replica. These completely replace **pg_hba** (no merging). If not defined, **pg_hba** is used.
   -  **pg\_hba\_standby\_leader**: (optional) role-specific pg_hba entries for standby_leader. These completely replace **pg_hba** (no merging). If not defined, **pg_hba** is used.

   -  **pg\_ident**: list of lines that Patroni will use to generate ``pg_ident.conf``. Patroni ignores this parameter if ``ident_file`` PostgreSQL parameter is set to a non-default value.

      -  **- mapname1 systemname1 pguser1**
      -  **- mapname1 systemname2 pguser2**

   -  **pg\_ident\_primary**: (optional) role-specific pg_ident entries for primary. These completely replace **pg_ident** (no merging). If not defined, **pg_ident** is used.
   -  **pg\_ident\_replica**: (optional) role-specific pg_ident entries for replica. These completely replace **pg_ident** (no merging). If not defined, **pg_ident** is used.
   -  **pg\_ident\_standby\_leader**: (optional) role-specific pg_ident entries for standby_leader. These completely replace **pg_ident** (no merging). If not defined, **pg_ident** is used.

    -  **pg\_hosts**: (PostgreSQL 19+ only) list of lines that Patroni will use to generate ``pg_hosts.conf``. Patroni ignores this parameter if ``hosts_file`` PostgreSQL parameter is set to a non-default value.

    -  **pg\_hosts\_primary**: (optional) role-specific pg_hosts entries for primary. These completely replace **pg_hosts** (no merging). If not defined, **pg_hosts** is used.
    -  **pg\_hosts\_replica**: (optional) role-specific pg_hosts entries for replica. These completely replace **pg_hosts** (no merging). If not defined, **pg_hosts** is used.
    -  **pg\_hosts\_standby\_leader**: (optional) role-specific pg_hosts entries for standby_leader. These completely replace **pg_hosts** (no merging). If not defined, **pg_hosts** is used.

-  **standby\_cluster**: if this section is defined, we want to bootstrap a standby cluster.

   -  **host**: an address of remote node
   -  **port**: a port of remote node
   -  **application\_name**: application name used by the standby leader when connecting to the remote primary. If omitted, Patroni uses the standby leader's node name.
   -  **primary\_slot\_name**: which slot on the remote node to use for replication. This parameter is optional, the default value is derived from the instance name (see function `slot_name_from_member_name`).
   -  **create\_replica\_methods**: an ordered list of methods that can be used to bootstrap standby leader from the remote primary, can be different from the list defined in :ref:`postgresql_settings`
   -  **restore\_command**: command to restore WAL records from the remote primary to nodes in a standby cluster, can be different from the list defined in :ref:`postgresql_settings`
   -  **archive\_cleanup\_command**: cleanup command for standby leader
   -  **recovery\_min\_apply\_delay**: how long to wait before actually apply WAL records on a standby leader

-  **member_slots_ttl**: retention time of physical replication slots for replicas when they are shut down. Default value: `30min`. Set it to `0` if you want to keep the old behavior (when the member key expires from DCS, the slot is immediately removed). The feature works only starting from PostgreSQL 11.
-  **slots**: define permanent replication slots. These slots will be preserved during switchover/failover. Permanent slots that don't exist will be created by Patroni. With PostgreSQL 11 onwards permanent physical slots are created on all nodes and their position is advanced every **loop_wait** seconds. For PostgreSQL versions older than 11 permanent physical replication slots are maintained only on the current primary. The logical slots are copied from the primary to a standby with restart, and after that their position advanced every **loop_wait** seconds (if necessary). Copying logical slot files performed via ``libpq`` connection and using either rewind or superuser credentials (see **postgresql.authentication** section). There is always a chance that the logical slot position on the replica is a bit behind the former primary, therefore application should be prepared that some messages could be received the second time after the failover. The easiest way of doing so - tracking ``confirmed_flush_lsn``. Enabling permanent replication slots requires **postgresql.use_slots** to be set to ``true``. If there are permanent logical replication slots defined Patroni will automatically enable the ``hot_standby_feedback``. Since the failover of logical replication slots is unsafe on PostgreSQL 9.6 and older and PostgreSQL version 10 is missing some important functions, the feature only works with PostgreSQL 11+.

   -  **my\_slot\_name**: the name of the permanent replication slot. If the permanent slot name matches with the name of the current node it will not be created on this node. If you add a permanent physical replication slot which name matches the name of a Patroni member, Patroni will ensure that the slot that was created is not removed even if the corresponding member becomes unresponsive, situation which would normally result in the slot's removal by Patroni. Although this can be useful in some situations, such as when you want replication slots used by members to persist during temporary failures or when importing existing members to a new Patroni cluster (see :ref:`Convert a Standalone to a Patroni Cluster <existing_data>` for details), caution should be exercised by the operator that these clashes in names are not persisted in the DCS, when the slot is no longer required, due to its effect on normal functioning of Patroni.

      -  **type**: slot type. Could be ``physical`` or ``logical``. If the slot is logical, you have to additionally define ``database`` and ``plugin``. If the slot is physical, you can optionally define ``cluster_type``.
      -  **database**: the database name where logical slots should be created.
      -  **plugin**: the plugin name for the logical slot.
      -  **cluster_type**: the type of cluster (``primary`` or ``standby``) the slot should only be created on, otherwise it will not be created or an already existing slot will be dropped.

-  **ignore\_slots**: list of sets of replication slot properties for which Patroni should ignore matching slots. This configuration/feature/etc. is useful when some replication slots are managed outside of Patroni. Any subset of matching properties will cause a slot to be ignored. On PostgreSQL 17 and later, this does not prevent Patroni from dropping inactive, non-temporary logical slots with ``failover=true`` and ``synced=false`` on a standby when another member holds the leader lock, even in pause mode.

   -  **name**: the name of the replication slot.
   -  **type**: slot type. Can be ``physical`` or ``logical``. If the slot is logical, you may additionally define ``database`` and/or ``plugin``.
   -  **database**: the database name (when matching a ``logical`` slot).
   -  **plugin**: the logical decoding plugin (when matching a ``logical`` slot).

-  **manage\_synchronized\_standby\_slots**: (PostgreSQL 17+ only) When enabled, Patroni automatically manages the ``synchronized_standby_slots`` parameter to keep it in sync with ``synchronous_standby_names``. This ensures that logical replication slots with ``failover=true`` are synchronized to the same physical standbys used for synchronous replication. Defaults to ``false`` (opt-in).

   .. note::
       This feature requires ``synchronous_mode: true`` or ``synchronous_mode: quorum`` to be enabled, as it manages which standbys receive synchronized logical slots based on the current synchronous replication topology.

   .. note::
       In ``quorum`` mode Patroni lists **all** sync standbys in ``synchronized_standby_slots``. Because PostgreSQL blocks logical slot advancement until **every** listed physical slot has caught up, logical replication may wait longer than the commit semantics require (which only need ``synchronous_node_count`` standbys to confirm). This is a conservative default that guarantees no data loss for logical replication; a permanently lagging standby will however permanently block logical slot advancement.

   .. note::
       When this feature is disabled, Patroni restores ``synchronized_standby_slots`` to whatever value the user has configured under ``postgresql.parameters`` (or removes the parameter entirely if none is set).

   .. note::
       When ``synchronous_mode_strict`` is enabled and no synchronous standby is currently
       available, Patroni sets ``synchronized_standby_slots`` to the same internal placeholder
       used for ``synchronous_standby_names`` (``__patroni_strict_sync_replica_placeholder__``).
       Since no replication slot with that name exists, PostgreSQL will repeatedly write the
       following to the logs::

           WARNING:  replication slot "__patroni_strict_sync_replica_placeholder__" specified in parameter "synchronized_standby_slots" does not exist
           DETAIL:  Logical replication is waiting on the standby associated with replication slot "__patroni_strict_sync_replica_placeholder__".
           HINT:  Create the replication slot "__patroni_strict_sync_replica_placeholder__" or amend parameter "synchronized_standby_slots".

       This is expected. It prevents logical replication slots from advancing until a
       synchronous standby is available, so that logical subscribers never receive changes
       ahead of physical replication confirming them. The warnings stop as soon as a
       synchronous standby reconnects.


   Example configuration:

   .. code:: YAML

       synchronous_mode: true
       manage_synchronized_standby_slots: true

Note: **slots** is a hashmap while **ignore_slots** is an array. For example:

.. code:: YAML

        slots:
          permanent_logical_slot_name:
            type: logical
            database: my_db
            plugin: test_decoding
          permanent_physical_slot_name:
            type: physical
          ...
        ignore_slots:
          - name: ignored_logical_slot_name
            type: logical
            database: my_db
            plugin: test_decoding
          - name: ignored_physical_slot_name
            type: physical
          ...

Note: When running PostgreSQL v11 or newer Patroni maintains physical replication slots on all nodes that could potentially become a leader, so that replica nodes keep WAL segments reserved if they are potentially required by other nodes. In case the node is absent and its member key in DCS gets expired, the corresponding replication slot is dropped after ``member_slots_ttl`` (default value is `30min`). You can increase or decrease retention based on your needs. Alternatively, if your cluster topology is static (fixed number of nodes that never change their names) you can configure permanent physical replication slots with names corresponding to the names of the nodes to avoid slots removal and recycling of WAL files while replica is temporarily down:

.. code:: YAML

        slots:
          node_name1:
            type: physical
          node_name2:
            type: physical
          node_name3:
            type: physical
          ...


.. warning::
   Permanent replication slots are synchronized only from the ``primary``/``standby_leader`` to replica nodes. That means, applications are supposed to be using them only from the leader node. Using them on replica nodes will cause indefinite growth of ``pg_wal`` on all other nodes in the cluster.
   An exception to that rule are physical slots that match the Patroni member names (created and maintained by Patroni). Those will be synchronized among all nodes as they are used for replication among them.


.. warning::
   Setting ``nostream`` tag on standby disables copying and synchronization of permanent logical replication slots on the node itself and all its cascading replicas if any.
