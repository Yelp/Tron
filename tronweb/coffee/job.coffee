# Jobs
# This file defines the models and views for Jobs and JobRuns.
#
# Flow:
# 1. Routes in routes.coffee match URLs like #job/name or #job/name/run
# 2. The router creates models from this file (Job, JobRun) and triggers API calls
# 3. When data returns, the views defined here render the Job information
window.modules = window.modules || {}
window.modules.job = module = {}


class window.Job extends Backbone.Model

    initialize: (options) =>
        super options
        options = options || {}
        @refreshModel = options.refreshModel

    idAttribute: "name"

    urlRoot: "/jobs"

    url: ->
        super() + "?include_action_graph=1"


class window.JobCollection extends Backbone.Collection

    initialize: (models, options) =>
        super options
        options = options || {}
        @refreshModel = options.refreshModel
        @filterModel = options.filterModel

    model: Job

    url: "/jobs?include_job_runs=1&include_action_graph=0"

    parse: (resp, options) =>
        resp['jobs']

    comparator: (job) =>
        job.get('name')


class window.JobRun extends Backbone.Model

    initialize: (options) =>
        super options
        options = options || {}
        @refreshModel = options.refreshModel

    idAttribute: "run_num"

    urlRoot: ->
        "/jobs/" + @get('name')

    url: =>
        super() + "?include_action_graph=1&include_action_runs=1"

    parse: (resp, options) =>
        resp['job_url'] = "#job/" + resp['job_name']
        resp


# Owning team, from the job's monitoring config
window.jobTeam = (job) ->
    job.get('monitoring')?.team or ''

window.uniqueTeams = (jobs) ->
    _.uniq(_.compact(jobTeam(job) for job in jobs)).sort()

window.matchTeam = buildMatcher(jobTeam, (team, query) -> team == query)

# Most recent run that has started. Runs are newest first and include the
# upcoming scheduled run, so skip anything that hasn't started yet.
module.lastStartedRun = (runs) ->
    _.find(runs or [], (run) -> run.state not in ['scheduled', 'queued', 'waiting'])

window.lastRunState = (job) ->
    module.lastStartedRun(job.get('runs'))?.state or ''


class window.JobListFilterModel extends FilterModel

    filterTypes:
        name:       buildMatcher(fieldGetter('name'), matchAny)
        status:     buildMatcher(fieldGetter('status'), _.str.startsWith)
        node_pool:  buildMatcher(nestedName('node_pool'), _.str.startsWith)
        team:       matchTeam
        last_run:   buildMatcher(lastRunState, _.str.startsWith)


class window.JobListView extends Backbone.View

    initialize: (options) =>
        @listenTo(@model, "sync", @render)
        @refreshView = new RefreshToggleView(model: @model.refreshModel)
        @filterView = new FilterView(model: @model.filterModel)
        @listenTo(@refreshView, 'refreshView', => @model.fetch())
        @listenTo(@filterView, "filter:change", @renderList)

    tagName: "div"

    className: "span12"

    template: _.template """
        <h1>
            <i class="icon-time icon-white"></i> Scheduled Jobs
            <span id="refresh"></span>
        </h1>
        <div id="filter-bar"></div>
        <div class="outline-block">
        <table class="table table-hover table-outline table-striped">
            <thead class="header">
                <tr>
                    <th class="span4">Name</th>
                    <th>Status</th>
                    <th>Schedule</th>
                    <th>Node Pool</th>
                    <th>Team</th>
                    <th>Last Run</th>
                    <th>Last Success</th>
                    <th>Next Run</th>
                </tr>
            </thead>
            <tbody>
            </tbody>
        </table>
        </div>
        """

    render: ->
        @$el.html @template()
        @renderFilter()
        @$('#refresh').html(@refreshView.render().el)
        @renderList()
        @

    renderList: =>
        models = @model.filter(@model.filterModel.createFilter())
        entry = (model) -> new JobListEntryView(model: model).render().el
        @$('tbody').html(entry(model) for model in models)

    renderFilter: =>
        @filterView.teams = uniqueTeams(@model.models)
        @$('#filter-bar').html(@filterView.render().el)


class JobListEntryView extends ClickableListEntry

    initialize: (options) =>
        @listenTo(@model, "change", @render)

    tagName: "tr"

    className: "clickable"

    template: _.template """
        <td><a href="#job/<%= name %>"><%= formatName(name) %></a></td>
        <td><%= formatState(status) %></td>
        <td><%= formatScheduler(scheduler) %></td>
        <td><%= displayNodePool(node_pool) %></td>
        <td><%- team %></td>
        <td><%= last_run ? formatState(last_run) : '' %></td>
        <td><%= dateFromNow(last_success, 'never') %></td>
        <td><%= dateFromNow(next_run, 'none') %></td>
        """

    render: ->
        context = _.extend {}, @model.attributes,
            team: jobTeam(@model)
            last_run: lastRunState(@model)
        @$el.html @template(context)
        makeTooltips(@$el)
        @


class JobRunTimelineEntry

    constructor: (@jobRun, @maxDate) ->

    toString: =>
        @jobRun.run_num

    getYAxisLink: =>
        "#job/#{@jobRun.job_name}/#{@jobRun.run_num}"

    getYAxisText: =>
        @jobRun.run_num

    getBarClass: =>
        @jobRun.state

    getStart: =>
        new Date(@jobRun.start_time || @jobRun.run_time)

    getEnd: =>
        return @maxDate if @jobRun.state == 'running'
        new Date(@jobRun.end_time || @jobRun.start_time || @jobRun.run_time)


class window.JobView extends Backbone.View

    initialize: (options) =>
        @listenTo(@model, "change", @render)
        @refreshView = new RefreshToggleView(model: @model.refreshModel)
        @jobRunListView = new module.JobRunListView(model: @model)
        @listenTo(@refreshView, 'refreshView', => @model.fetch())
        sliderModel = new JobRunListSliderModel(@model)
        @sliderView = new modules.views.SliderView(model: sliderModel)
        @listenTo(@sliderView, "slider:change", @renderTimeline)
        @currentDate = new Date()

    tagName: "div"

    className: "span12"

    template: _.template """
        <div class="row">
            <div class="span12">
                <h1>
                    <small>Job</small>
                    <%= formatName(name) %>
                    <span id="refresh"></span>
                </h1>
            </div>
            <div class="span4 outline-block">
                <h2>Details</h2>
                <div>
                <table class="table details">
                    <tbody>
                    <tr><td>Status</td>
                        <td><%= formatState(status) %></td></tr>
                    <tr><td>Node pool</td>
                        <td><%= displayNodePool(node_pool) %></td></tr>
                    <tr><td>Schedule</td>
                        <td><%= formatScheduler(scheduler) %></td></tr>
                    <tr><td>Settings</td>
                        <td><%= settings %></td></tr>
                    <tr><td>Last success</td>
                        <td><%= dateFromNow(last_success) %></td></tr>
                    <tr><td>Next run</td>
                        <td><%= dateFromNow( next_run) %></td></tr>
                    </tbody>
                </table>
                </div>
            </div>
            <div class="span8 outline-block">
                <h2>Action Graph</h2>
                <div id="action-graph" class="graph job-view"></div>
            </div>

            <div class="span12 outline-block">
              <h2>Timeline</h2>
              <div>
                <div id="slider-chart"></div>
                <div id="timeline-graph"></div>
              </div>
            </div>

            <div id="job-runs"></div>
        </div>
        """


    renderGraph: =>
        new GraphView(
            model: @model.get('action_graph')
            buildContent: (d) ->
                window.modules.graph.tooltips.buildTooltipContent(d)
            height: @$('table.details').height()
        ).render()


    renderTimeline: =>
        jobRuns = @model.get('runs')[...@sliderView.displayCount]
        jobRuns = (new JobRunTimelineEntry(run, @currentDate) for run in jobRuns)
        new modules.timeline.TimelineView(model: jobRuns).render()

    formatSettings: (attrs) =>
        template = _.template """
            <span class="label-icon tt-enable" title="<%= title %>">
                <i class="icon-<%= icon %>"></i>
            </span>
            """

        [icon, title] = if attrs.allow_overlap
            ['layers', "Allow overlapping runs"]
        else if attrs.queueing
            ['circlepauseempty', "Queue overlapping runs"]
        else
            ['remove-circle', "Cancel overlapping runs"]

        content = if attrs.all_nodes
            template(icon: 'treediagram', title: "Run on all nodes")
        else
            ""
        template(icon: icon, title: title) + content

    render: ->
        @$el.html @template _.extend {},
            @model.attributes,
            settings: @formatSettings(@model.attributes)

        @$('#job-runs').html(@jobRunListView.render().el)
        @$('#refresh').html(@refreshView.render().el)
        @renderGraph()
        @renderTimeline()
        @$('#slider-chart').html @sliderView.render().el
        makeTooltips(@$el)
        modules.views.makeHeaderToggle(@$el)
        @


class JobRunListSliderModel

    constructor: (@model) ->

    length: =>
        @model.get('runs').length


class module.JobRunListView extends Backbone.View

    initialize: (options) =>
        sliderModel = new JobRunListSliderModel(@model)
        @sliderView = new modules.views.SliderView(model: sliderModel)
        @listenTo(@sliderView, "slider:change", @renderList)

    tagName: "div"

    className: "span12 outline-block"

    template: _.template """
        <h2>Job Runs</h2>
        <div>
        <div id="slider-table"></div>
        <table class="table table-hover table-outline table-striped">
            <thead class="sub-header">
                <tr>
                    <th>Id</th>
                    <th>State</th>
                    <th>Node</th>
                    <th>Start</th>
                    <th>End</th>
                    <th>Duration</th>
                </tr>
            </thead>
            <tbody class="jobruns">
            </tbody>
        </table>
        </div>
        """

    renderList: =>
        entry = (jobrun) ->
            new JobRunListEntryView(model:new JobRun(jobrun)).render().el
        models = @model.get('runs')[...@sliderView.displayCount]
        @$('tbody').html(entry(model) for model in models)

    render: =>
        @$el.html @template(@model.attributes)
        @$('#slider-table').html @sliderView.render().el
        @renderList()
        @

module.formatManualRun = (manual) ->
    if ! manual then "" else """
        <span class="label label-manual">
            <i class="icon-hand-down icon-white tt-enable" title="Manual run"></i>
        </span>
    """

formatInterval = (interval) ->
    humanized = getDuration(interval).humanize()
    """
        <span class="tt-enable" title="#{interval}">
         #{humanized}
        </span>
    """

# TODO: TRON-1761 - Fix cron validation. Would be nice to not have all these...
window.formatScheduler = (scheduler) ->
    [icon, value] = switch scheduler.type
        when 'interval' then ['icon-time', formatInterval(scheduler.value)]
        when 'groc'     then ['icon-calendarthree', scheduler.value]
        when 'daily'    then ['icon-notestasks', scheduler.value]
        when 'cron'     then ['icon-calendaralt-cronjobs', scheduler.value]

    _.template("""
            <i class="<%= icon %> tt-enable"
                title="<%= type %> scheduler"></i>
        <span class="scheduler label label-clear">
            <%= value %>
        </span>
        <% if (jitter) { %>
            <i class="icon-random tt-enable" title="Jitter<%= jitter %>"></i>
        <% } %>
    """)(
         icon: icon
         type: scheduler.type
         value: value
         jitter: scheduler.jitter)


class JobRunListEntryView extends ClickableListEntry

    initialize: (options) =>
        @listenTo(@model, "change", @render)

    tagName: "tr"

    className: "clickable"

    template: _.template """
        <td>
            <a href="#job/<%= job_name %>/<%= run_num %>"><%= run_num %></a>
            <%= modules.job.formatManualRun(manual) %>
        </td>
        <td><%= formatState(state) %></td>
        <td><%= displayNode(node) %></td>
        <td><%= dateFromNow(start_time || run_time, "Unknown") %></td>
        <td><%= dateFromNow(end_time, "") %></td>
        <td><%= duration %></td>
        """

    render: ->
        @$el.html @template(@model.attributes)
        makeTooltips(@$el)
        @


class window.JobRunView extends Backbone.View

    initialize: (options) =>
        @listenTo(@model, "change", @render)
        @refreshView = new RefreshToggleView(model: @model.refreshModel)
        @listenTo(@refreshView, 'refreshView', => @model.fetch())

    tagName: "div"

    className: "span12"

    template: _.template """
         <div class="row">
            <div class="span12">
                <h1>
                    <small>Job Run</small>
                    <a href="<%= job_url %>">
                        <%= formatName(job_name) %></a>.<%= run_num %>
                    <span id="filter"</span>
                </h1>

            </div>
            <div class="span4 outline-block">
                <h2>Details</h2>
                <div>
                <table class="table details">
                    <tr><td class="span2">State</td>
                        <td><%= formatState(state) %></td></tr>
                    <tr><td>Node</td>
                        <td><%= displayNode(node) %></td></tr>
                    <tr><td>Scheduled</td>
                        <td>
                            <%= modules.job.formatManualRun(manual) %>
                            <span class="label label-clear"><%= run_time %></span>
                        </td></tr>
                    <tr><td>Start</td>
                        <td><%= dateFromNow(start_time, '') %></td>
                    </tr>
                    <tr><td>End</td>
                        <td><%= dateFromNow(end_time, '') %></td>
                    </tr>
                    <tr><td>Duration</td>
                        <td><%= duration %></td>
                    </tr>
                </table>
                </div>
            </div>
            <div class="span8 outline-block">
                <h2>Action Graph</h2>
                <div id="action-graph" class="graph job-view"></div>
            </div>

            <div class="span12 outline-block">
              <h2>Timeline</h2>
              <div>
                <div id="slider-chart"></div>
                <div id="timeline-graph"></div>
              </div>
            </div>

            <div class="span12 outline-block">
                <h2>Action Runs</h2>
                <div>
                <table class="table table-hover table-outline">
                    <thead class="sub-header">
                        <tr>
                            <th>Name</th>
                            <th>State</th>
                            <th class="span3">Command</th>
                            <th>Node</th>
                            <th>Start</th>
                            <th>End</th>
                            <th>Duration</th>
                        </tr>
                    </thead>
                    <tbody class="actionruns">
                    </tbody>
                </table>
                </div>
            </div>
        </div>
        """

    renderList: (actionRuns) =>
        entry = (run) =>
            run['job_name'] = @model.get('job_name')
            run['run_num'] =  @model.get('run_num')
            model = new modules.actionrun.ActionRun(run)
            new modules.actionrun.ActionRunListEntryView(model: model).render().el
        @$('tbody.actionruns').html(entry(model) for model in actionRuns)

    getMaxDate: =>
        actionRuns = @model.get('runs')
        dates = (r.end_time || r.start_time for r in actionRuns)
        dates = (new Date(date) for date in dates when date?)
        dates.push(new Date(@model.get('run_time')))
        _.max(dates)

    renderTimeline: (actionRuns) =>
        maxDate = @getMaxDate()
        actionRuns = for actionRun in actionRuns
            new modules.actionrun.ActionRunTimelineEntry(actionRun, maxDate)

        new modules.timeline.TimelineView(
            model: actionRuns
            margins:
                left: 150
        ).render()

    popupTemplate: _.template """
        <div class="tooltip-header">
            <h4><%= name %></h4>
            <span class="state-badge"><%= formatState(state) %></span>
        </div>
        <div class="tooltip-content">
            <code class="command"><%= command || raw_command %></code>
        </div>
        """

    renderGraph: =>
        @originalActionGraph = @model.get('action_graph')

        @actionLookup = {}
        for action in @originalActionGraph
            @actionLookup[action.name] = action

        new GraphView(
            model: @originalActionGraph
            # Look up the full action data before passing to template. This allows us to show action state on the popup tooltip.
            buildContent: (nodeData) =>
                window.modules.graph.tooltips.buildTooltipContent(nodeData, {actionLookup: @actionLookup})
            nodeClass: (d) ->
                "node #{d.state || 'unknown'}"
            height: @$('table.details').height()
        ).render()

    sortActionRuns: =>
        maxDate = @getMaxDate()
        getStart = (item) ->
            if item.start_time then new Date(item.start_time) else maxDate
        _.sortBy @model.get('runs'), getStart

    render: =>
        @$el.html @template(@model.attributes)
        @$('#filter').html(@refreshView.render().el)
        actionRuns = @sortActionRuns()
        @renderList(actionRuns)
        @renderGraph()
        @renderTimeline(actionRuns)
        makeTooltips(@$el)
        modules.views.makeHeaderToggle(@$el)
        @
