-module(elysium_prometheus).
-author("leo").

%% API
-export([setup/0]).
-export([report_metrics/3, cmd_details/2, query_target/2, collect_enabled/0]).


-define(DEFAULT_REGISTRY, default).
-define(DEFAULT_MACHINE_NAME, try config:get_env(machine_name, "anonymous_machine") catch _:_ -> "anonymous_machine" end).


setup() ->
    is_prometheus_started() andalso do_setup().

is_prometheus_started() ->
    [AppName || {AppName, _, _} <- application:which_applications(), AppName == prometheus] == [prometheus].

do_setup() ->
    Get_Connection_Duration_Buckets =
        case application:get_env(elysium, prometheus_default_cassandra_get_connection_duration_buckets, [10, 100, 500, 1000, 2500, 5000, 10000, 50000, 100000, 250000, 500000, 1000000]) of
            {ok, V1} -> V1;
            V2 -> V2
        end,
    prometheus_histogram:declare([
        {name, cassandra_get_connection_duration_microseconds},
        {registry, ?DEFAULT_REGISTRY},
        {labels, [machine_name, destination_keyspace, destination_table, command_type]},
        {buckets, Get_Connection_Duration_Buckets},
        {help, "The time to get cassandra connection from connection pool in microseconds."}]),
    Exec_Cmd_Duration_Buckets =
        case application:get_env(elysium, prometheus_default_cassandra_exec_cmd_duration_buckets, [10, 100, 500, 1000, 2500, 5000, 10000, 50000, 100000, 250000, 500000, 1000000]) of
            {ok, V3} -> V3;
            V4 -> V4
        end,
    prometheus_histogram:declare([
        {name, cassandra_exec_cmd_duration_microseconds},
        {registry, ?DEFAULT_REGISTRY},
        {labels, [machine_name, destination_keyspace, destination_table, command_type]},
        {buckets, Exec_Cmd_Duration_Buckets},
        {help, "The time to execute cassandra commands against DB in microseconds."}]).

%% Cmd_Details comes from cmd_details/2, computed by the caller, so this
%% (spawned) call never holds the query values.
report_metrics(Metric_Name, Cmd_Details, Duration) ->
    case if_collect_cassandra_metrics() of
        false ->
            ok;
        true ->
            case Cmd_Details of
                undefined ->
                    ok;
                {Cmd_Type, KeySpace, Table} ->
                    prometheus_histogram:observe(Metric_Name, [?DEFAULT_MACHINE_NAME, KeySpace, Table, Cmd_Type], Duration)
            end
    end.

%% {Cmd_Type, KeySpace, Table} for a query, or undefined. Never raises: a crash
%% here would put the query values into a crash report.
cmd_details(Fun, Args) ->
    try get_cmd_details(Fun, Args) of
        {_Cmd_Type, KeySpace, Table} = Details ->
            %% The parser splits on spaces only: a query written without them
            %% would hand back part of its values as keyspace or table.
            case is_identifier(KeySpace) andalso is_identifier(Table) of
                true  -> Details;
                false -> undefined
            end;
        _ ->
            undefined
    catch _:_ -> undefined
    end.

is_identifier([_ | _] = S) ->
    lists:all(fun(C) -> (C >= $a andalso C =< $z) orelse (C >= $A andalso C =< $Z)
                            orelse (C >= $0 andalso C =< $9) orelse C =:= $_
              end, S);
is_identifier(_) ->
    false.

%% The first token if it is a known CQL verb, else other.
query_verb(Query) ->
    Verb = hd(string:tokens(lists:flatten(Query), " ") ++ [""]),
    case lists:member(Verb, ["SELECT", "INSERT", "UPDATE", "DELETE", "CREATE", "ALTER", "DROP",
                             "TRUNCATE", "USE", "BEGIN", "APPLY", "GRANT", "REVOKE", "LIST"]) of
        true  -> Verb;
        false -> other
    end.

%% "INSERT keyspace.table" or "unknown": safe to log, never holds values.
%% Only the text before the first quote is parsed, so a quoted literal can
%% never be taken for the keyspace or table.
query_target(Fun, [Query | Rest]) ->
    case cmd_details(Fun, [before_literal(Query) | Rest]) of
        {Cmd_Type, KeySpace, Table} -> Cmd_Type ++ " " ++ KeySpace ++ "." ++ Table;
        _                           -> "unknown"
    end;
query_target(_Fun, _Args) ->
    "unknown".

before_literal(Query) ->
    case catch unicode:characters_to_list(Query) of
        Chars when is_list(Chars) -> lists:takewhile(fun(C) -> not lists:member(C, "'\"$") end, Chars);
        _                         -> ""
    end.

collect_enabled() ->
    if_collect_cassandra_metrics().

if_collect_cassandra_metrics() ->
    try config:get_env(prometheus_collect_cassandra_metrics, false)
    catch _:_ -> false
    end.

get_cmd_details(run_perform, [Query]) ->
    do_get_cmd_details(Query);
get_cmd_details(execute_prepared_query_internal, [Query, _Values]) ->
    do_get_cmd_details(Query);
get_cmd_details(run_insert, [Query, _Values]) ->
    do_get_cmd_details(Query);
%% following Funs are actually not used.
%% add to avoid any crash
get_cmd_details(run_prepare, _) ->
    undefined;
get_cmd_details(run_execute, _) ->
    undefined.

do_get_cmd_details(Query) ->
    case Query of
        ["SELECT ", _, " FROM ", Key | _] ->
            [KeySpace, Table] = string:tokens(Key, "."),
            {"SELECT", KeySpace, Table};
        _ ->
            case string:tokens(lists:flatten(Query), " ") of
                ["INSERT", "INTO", Key | _] ->
                    [KeySpace, Table] = string:tokens(Key, "."),
                    {"INSERT", KeySpace, Table};
                ["SELECT", "count(*)", "FROM", Key | _] ->
                    [KeySpace, Table] = string:tokens(Key, "."),
                    {"SELECT", KeySpace, Table};
                ["SELECT", _, "FROM", Key | _] ->
                    [KeySpace, Table] = string:tokens(Key, "."),
                    {"SELECT", KeySpace, Table};
                ["UPDATE", Key | _] ->
                    [KeySpace, Table] = string:tokens(Key, "."),
                    {"UPDATE", KeySpace, Table};
                ["DELETE", "FROM", Key | _] ->
                    [KeySpace, Table] = string:tokens(Key, "."),
                    {"DELETE", KeySpace, Table};
                ["CREATE", "TABLE", "IF", "NOT", "EXISTS", Key | _] ->
                    [KeySpace, Table] = string:tokens(Key, "."),
                    {"CREATE", KeySpace, Table};
                ["CREATE", "TABLE", Key | _] ->
                    [KeySpace, Table] = string:tokens(Key, "."),
                    {"CREATE", KeySpace, Table};
                ["CREATE", "COLUMNFAMILY", Key | _] ->
                    [KeySpace, Table] = string:tokens(Key, "."),
                    {"CREATE", KeySpace, Table};
                _ ->
                    %% Only the verb: some queries carry their values inline.
                    lager:warning("Unrecognized Cassandra Query type ~p when report to prometheus",
                                  [query_verb(Query)]),
                    undefined
            end
    end.
