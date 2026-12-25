Feature: synchronous mode right after bootstrap

  Scenario: check that a replica missing in the sync key is not promoted
    # with a long loop_wait the primary is stopped before its next HA loop
    Given I start postgres-0 with dynamic configuration {"ttl": 90, "loop_wait": 60, "synchronous_mode": true}
    Then postgres-0 is a leader after 10 seconds
    When I start postgres-1
    And I shut down postgres-0
    Then there is one of ["I am (postgres-1), the leader with the lock", "because i am not the healthiest node"] INFO in the postgres-1 patroni log after 20 seconds
    And postgres-1 role is the secondary after 2 seconds
