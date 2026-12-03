const clusterApi = '/api/helix/helix.default/clusters';

function mockClusterList() {
  cy.intercept('GET', clusterApi, { clusters: ['Demo'] });
  cy.intercept('GET', '/api/user/can', { body: false });
}

function expectCenteredLabels(labels: string[]) {
  for (const label of labels) {
    cy.contains('mat-button-toggle button', label).should(($button) => {
      const button = $button[0].getBoundingClientRect();
      const text = $button
        .find('.mat-button-toggle-label-content')[0]
        .getBoundingClientRect();
      expect(text.x + text.width / 2).to.be.closeTo(
        button.x + button.width / 2,
        1,
      );
      expect(text.y + text.height / 2).to.be.closeTo(
        button.y + button.height / 2,
        1,
      );
    });
  }
}

describe('Cluster configuration', () => {
  beforeEach(() => {
    mockClusterList();
    cy.intercept('GET', `${clusterApi}/Demo`, { id: 'Demo', instances: [] });
    cy.intercept('GET', `${clusterApi}/Demo/configs`, {
      id: 'Demo',
      simpleFields: Object.fromEntries(
        Array.from({ length: 60 }, (_, i) => [`field_${i}`, 'value']),
      ),
    }).as('config');
    cy.visit('/helix.default/Demo/configs');
    cy.wait('@config');
  });

  it('Centers all three view labels inside their buttons', () => {
    expectCenteredLabels(['Table View', 'Tree View', 'JSON View']);
  });

  it('Shows more JSON lines when expanded and restores the compact editor', () => {
    cy.contains('button', 'JSON View').click();
    cy.get('ace-editor').contains('"field_0"');
    cy.get('ace-editor .ace_line').then(($lines) => {
      const compactLineCount = $lines.length;
      cy.contains('button', 'Expand JSON')
        .should('have.attr', 'aria-expanded', 'false')
        .click();
      cy.get('ace-editor .ace_line').should(
        'have.length.greaterThan',
        compactLineCount,
      );
      cy.contains('button', 'Collapse JSON')
        .should('have.attr', 'aria-expanded', 'true')
        .click();
      cy.get('ace-editor .ace_line').should('have.length', compactLineCount);
    });
  });
});

describe('Resource JSON views', () => {
  for (const tab of ['externalView', 'idealState']) {
    it(`Expands the ${tab} JSON editor`, () => {
      mockClusterList();
      cy.intercept('GET', `${clusterApi}/Demo/resources/Resource`, {
        idealState: {
          id: 'Resource',
          simpleFields: { NUM_PARTITIONS: '1', REBALANCE_MODE: 'FULL_AUTO' },
        },
        externalView: {
          id: 'Resource',
          mapFields: { p0: { host: 'ONLINE' } },
        },
      }).as('resource');
      cy.visit(`/helix.default/Demo/resources/Resource/${tab}`);
      cy.wait('@resource');
      cy.contains('button', 'JSON View').click();
      cy.get('ace-editor').contains(
        tab === 'idealState' ? '"NUM_PARTITIONS"' : '"ONLINE"',
      );
      cy.contains('button', 'Expand JSON').click();
      cy.get('ace-editor').should(($editor) => {
        expect($editor.height()).to.be.greaterThan(300);
      });
    });
  }
});

describe('Workflow JSON view', () => {
  it('Centers view labels and keeps JSON branches expandable', () => {
    mockClusterList();
    cy.intercept('GET', `${clusterApi}/Demo/workflows/Workflow`, {
      id: 'Workflow',
      WorkflowConfig: { IsJobQueue: 'false' },
      WorkflowContext: { STATE: 'COMPLETED' },
    });
    cy.visit('/helix.default/Demo/workflows/Workflow');
    expectCenteredLabels(['Graph View', 'List View', 'JSON View']);
    cy.contains('button', 'JSON View').click();
    cy.contains('ngx-json-viewer .segment-key', 'WorkflowConfig').click();
    cy.contains('ngx-json-viewer .segment-key', 'IsJobQueue').should(
      'not.exist',
    );
    cy.contains('ngx-json-viewer .segment-key', 'WorkflowConfig').click();
    cy.contains('ngx-json-viewer .segment-key', 'IsJobQueue').should(
      'be.visible',
    );
  });
});
